using System;
using System.Collections.Generic;
using SPS.Abstractions;

namespace SPS.Student
{
    public sealed class MorozovProfitPolicy : ISystemPolicy
    {
        private readonly Dictionary<string, TimeSpan> lastRead = new Dictionary<string, TimeSpan>();
        private TimeSpan heartbeatLimit = TimeSpan.FromSeconds(2.5);
        private TimeSpan lastApiPressure;
        private TimeSpan lastWorkerPressure;
        private double workerSecondPrice;

        // Срок клиента неизвестен. Используем общий диапазон из условия,
        // чтобы не ставить позднюю дорогую задачу перед той, которая ещё успевает.
        private static double PaymentChance(double finish)
        {
            if (finish <= 15) return 1;
            return Math.Clamp((60 - finish) / 45, 0.02, 1);
        }

        public IRequestPolicy RpcPolicy { get; } = new AdaptiveRequestPolicy();

        public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
        {
            // Верхний предел из условия, а не угадывание терпения отдельного клиента.
            // Поздние запросы не должны бесконечно занимать ресурсы.
            if (request.Kind == RequestKind.Metadata)
            {
                return TimeSpan.FromSeconds(1.5);
            }
            if (request.Kind == RequestKind.Preview)
            {
                return TimeSpan.FromSeconds(3);
            }
            return TimeSpan.FromSeconds(60);
        }

        public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
        {
            CacheEntryInfo? entry = context.Entry;
            TimeSpan freshUntil = context.Request.MaxDataAge;
            TimeSpan deliveryReserve = TimeSpan.FromMilliseconds(5);

            // TTL отвечает за хранение. Свежесть считаем от чтения в базе,
            // а не от момента записи в кэш.
            if (entry != null && entry.ExpiresAt > context.Now &&
                context.Now - entry.SourceObservedAt + deliveryReserve <= freshUntil)
            {
                lastRead[entry.Key] = context.Now;
                return CacheReadDecision.ServeCached();
            }

            // Две загрузки одного ключа зря занимают сервер. Но к слишком старой
            // загрузке не присоединяемся: её результат может уже не подойти.
            FetchInfo? best = null;
            foreach (FetchInfo fetch in context.PendingFetches)
            {
                if (context.Now - fetch.StartedAt + deliveryReserve <= freshUntil &&
                    (best == null || fetch.StartedAt > best.StartedAt))
                {
                    best = fetch;
                }
            }

            if (best != null)
            {
                return CacheReadDecision.JoinFetch(best.Id);
            }
            return CacheReadDecision.StartFetch();
        }

        public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
        {
            if (context.Value.SizeBytes > context.CapacityBytes)
            {
                return CacheWriteDecision.Skip();
            }

            long freeBytes = context.CapacityBytes - context.Value.SizeBytes;
            List<CacheEntryInfo> candidates = new List<CacheEntryInfo>();

            foreach (CacheEntryInfo entry in context.Entries)
            {
                if (entry.Key == context.Value.Key)
                {
                    // Две загрузки могут финишировать не в порядке чтения.
                    if (entry.SourceObservedAt > context.Value.SourceObservedAt)
                    {
                        return CacheWriteDecision.Skip();
                    }
                }
                else
                {
                    freeBytes -= entry.SizeBytes;
                    candidates.Add(entry);
                }
            }

            // За один проход собираем кандидатов, затем сортируем по давности.
            // Это дешевле повторного поиска минимума при нескольких удалениях.
            List<string> evictions = new List<string>();
            if (freeBytes < 0)
            {
                candidates.Sort((left, right) => LastUse(left).CompareTo(LastUse(right)));
                foreach (CacheEntryInfo entry in candidates)
                {
                    freeBytes += entry.SizeBytes;
                    evictions.Add(entry.Key);
                    if (freeBytes >= 0) break;
                }
            }
            if (freeBytes < 0)
            {
                return CacheWriteDecision.Skip();
            }

            lastRead[context.Value.Key] = context.Now;
            return CacheWriteDecision.Retain(TimeSpan.FromSeconds(30), evictions.ToArray());
        }

        private TimeSpan LastUse(CacheEntryInfo entry)
        {
            if (lastRead.TryGetValue(entry.Key, out TimeSpan time))
            {
                return time;
            }
            return entry.SourceObservedAt;
        }

        public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
        {
            EndpointInfo? best = null;
            double bestLoad = double.PositiveInfinity;
            foreach (EndpointInfo endpoint in context.Endpoints)
            {
                // На свободный и быстрый API запрос попадёт с меньшим ожиданием.
                double load = (endpoint.OutstandingCalls + 1.0) / (endpoint.Slots * endpoint.Speed);
                if (load < bestLoad)
                {
                    best = endpoint;
                    bestLoad = load;
                }
            }
            if (best == null)
            {
                return null;
            }
            return EndpointSelectionDecision.Assign(best.Id);
        }

        public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
        {
            EndpointInfo endpoint = context.Endpoint;
            if (endpoint.Role == InstanceRole.Worker)
            {
                if (endpoint.LastHeartbeat.HasValue &&
                    context.Now - endpoint.LastHeartbeat.Value > heartbeatLimit)
                {
                    return EndpointDecision.Block();
                }
                return EndpointDecision.Allow();
            }

            // Не закрываем API из-за одного сетевого сбоя. После серии ошибок
            // ждём небольшую паузу и открываем трафик только после удачной пробы.
            if (context.RecentResults.Count == 0)
            {
                return EndpointDecision.Allow();
            }
            CallResultInfo last = context.RecentResults[context.RecentResults.Count - 1];
            if (last.Outcome == RequestOutcome.Success)
            {
                return EndpointDecision.Allow();
            }
            if (endpoint.Mode != EndpointMode.AllowTraffic)
            {
                if (context.Now - last.Time >= TimeSpan.FromMilliseconds(750))
                {
                    return EndpointDecision.Probe();
                }
                return EndpointDecision.Block();
            }
            int failures = 0;
            for (int i = context.RecentResults.Count - 1; i >= 0; i--)
            {
                CallResultInfo result = context.RecentResults[i];
                if (result.Outcome == RequestOutcome.Success || context.Now - result.Time > TimeSpan.FromSeconds(3))
                {
                    break;
                }
                failures++;
            }
            if (failures >= 2)
            {
                return EndpointDecision.Block();
            }
            return EndpointDecision.Allow();
        }

        public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
        {
            EndpointInfo? worker = null;
            foreach (EndpointInfo candidate in context.AvailableWorkers)
            {
                if (worker == null || candidate.Speed > worker.Speed)
                {
                    worker = candidate;
                }
            }
            if (worker == null)
            {
                return null;
            }

            JobInfo? best = null;
            double bestScore = double.NegativeInfinity;
            foreach (JobInfo job in context.QueuedJobs)
            {
                double work = Math.Max(0.25, job.Request.EstimatedWorkSeconds / worker.Speed);
                double age = (context.Now - job.Request.CreatedAt).TotalSeconds;
                // При равной цене короткая работа раньше освобождает слот.
                // Бонус за ожидание не даёт длинным работам постоянно уступать.
                double expectedRevenue = (double)job.Request.Revenue * PaymentChance(age + work);
                double score = expectedRevenue / work + Math.Min(age, 12) * 0.015;
                if (score > bestScore)
                {
                    best = job;
                    bestScore = score;
                }
            }
            if (best == null)
            {
                return null;
            }
            return JobAssignmentDecision.Assign(best.Id, worker.Id);
        }

        public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
        {
            JobInfo job = context.Job;
            if (job.AssignedAt.HasValue)
            {
                TimeSpan lastSignal = job.AssignedAt.Value;
                if (job.LastHeartbeat.HasValue)
                {
                    lastSignal = job.LastHeartbeat.Value;
                }

                // Пропуск одного heartbeat обычен. После нескольких пропусков
                // возвращаем задачу в очередь, но ограничиваем число перезапусков.
                if (job.Attempt < 4 && context.Now - lastSignal > heartbeatLimit)
                {
                    return JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(250));
                }
            }
            return JobRecoveryDecision.KeepWaiting();
        }

        public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
        {
            SystemSettings settings = context.Settings;
            int apis = 0;
            int healthyApiSlots = 0;
            int workers = 0;
            int freeWorkerSlots = 0;
            int busyWorkerSlots = 0;
            foreach (EndpointInfo instance in context.Instances)
            {
                if (instance.State != InstanceState.Ready && instance.State != InstanceState.Starting)
                    continue;
                bool healthy = instance.Mode == EndpointMode.AllowTraffic;
                if (instance.Role == InstanceRole.Api)
                {
                    apis++;
                    if (healthy) healthyApiSlots += instance.Slots;
                }
                else
                {
                    workers++;
                    if (healthy)
                    {
                        busyWorkerSlots += instance.AssignedJobs;
                        freeWorkerSlots += Math.Max(0, instance.Slots - instance.AssignedJobs);
                    }
                }
            }

            // Держим минимум один API. При очереди берём ещё один; если
            // очередь исчезла, не продлеваем оплату простаивающих экземпляров.
            int wantApis = Math.Max(1, apis);
            bool apiPressure = context.PendingCalls > healthyApiSlots;
            if (apiPressure)
            {
                wantApis++;
                lastApiPressure = context.Now;
            }
            else if (context.Now - lastApiPressure > settings.Api.StartupDelay * 3)
            {
                wantApis = Math.Max(1, apis - 1);
            }

            double startup = settings.Worker.StartupDelay.TotalSeconds;
            double queueWork = 0;
            double queueMargin = 0;
            foreach (JobInfo job in context.QueuedJobs)
            {
                double work = Math.Max(0.25, job.Request.EstimatedWorkSeconds / settings.Worker.Speed);
                double age = (context.Now - job.Request.CreatedAt).TotalSeconds;
                double earned = (double)job.Request.Revenue * PaymentChance(age + startup + work);
                double cost = work * workerSecondPrice / settings.Worker.Slots;
                if (earned > cost)
                {
                    queueWork += work;
                    queueMargin += earned - cost;
                }
            }

            // Старт нового воркера окупается, только если в очереди есть
            // достаточно работы и ожидаемая выручка покрывает время запуска.
            int wantWorkers = workers;
            double backlogPerSlot = Math.Max(1, startup);
            double unpaidQueueWork = queueWork - freeWorkerSlots * backlogPerSlot;
            if (unpaidQueueWork > 0 && queueMargin > startup * workerSecondPrice)
            {
                int add = (int)Math.Min(settings.MaximumWorkers,
                    Math.Ceiling(unpaidQueueWork / (backlogPerSlot * settings.Worker.Slots)));
                int affordable = settings.MaximumWorkers;
                if (workerSecondPrice > 0)
                    affordable = (int)Math.Min(affordable, queueMargin / (startup * workerSecondPrice));
                wantWorkers = workers + Math.Min(add, affordable);
                lastWorkerPressure = context.Now;
            }
            else if (queueWork > 0 || freeWorkerSlots == 0 && busyWorkerSlots > 0)
            {
                lastWorkerPressure = context.Now;
            }
            else if (context.Now - lastWorkerPressure > settings.Worker.StartupDelay)
            {
                // Снижаем цель не ниже числа занятых воркеров.
                // Если работы совсем нет, число воркеров может дойти до нуля.
                int busyInstances = 0;
                foreach (EndpointInfo instance in context.Instances)
                    if (instance.Role == InstanceRole.Worker && instance.State == InstanceState.Ready
                        && instance.AssignedJobs > 0)
                        busyInstances++;
                wantWorkers = Math.Max(busyInstances, Math.Max(0, workers - 1));
            }

            // Оставляем место одному API и при необходимости ещё одному,
            // если уже накопились запросы. Остаток отдаём воркерам.
            int units = settings.ComputeUnitLimit;
            int apisToReserve = apiPressure ? Math.Min(wantApis, 2) : 1;
            int apiCount = Math.Min(apisToReserve, Math.Min(settings.MaximumApis, units / settings.Api.ComputeUnits));
            units -= apiCount * settings.Api.ComputeUnits;
            int workerCount = Math.Min(wantWorkers, Math.Min(settings.MaximumWorkers, units / settings.Worker.ComputeUnits));
            units -= workerCount * settings.Worker.ComputeUnits;
            int extraApis = Math.Max(0, Math.Min(wantApis, settings.MaximumApis) - apiCount);
            apiCount += Math.Min(extraApis, units / settings.Api.ComputeUnits);
            return new CapacityPlan(apiCount, workerCount);
        }

        public void Observe(SystemObservation observation)
        {
            if (observation.Kind == ObservationKind.SimulationStarted && observation.Settings != null)
            {
                workerSecondPrice = (double)observation.Settings.Worker.PricePerSecond;
                heartbeatLimit = TimeSpan.FromMilliseconds(
                    Math.Max(2500, observation.Settings.HeartbeatInterval.TotalMilliseconds * 5));
            }
            if (observation.Kind == ObservationKind.CacheEntryRemoved && observation.Key != null)
            {
                lastRead.Remove(observation.Key);
            }
        }

        // RPC-стратегия из первой работы. Для SPS добавлены повторы
        // при временном отказе или недоступности, но не при отказе самой политики.
        private sealed class AdaptiveRequestPolicy : IRequestPolicy
        {
            private const double StartTimeoutMs = 200;
            private const double MinTimeoutMs = 25;
            private const double MaxTimeoutMs = 5000;

            private bool hasMeasurement;
            private double averageMs;
            private double deviationMs;
            private double timeoutFloorMs = MinTimeoutMs;

            public TimeSpan GetTimeout(RequestContext context, Random random)
            {
                double timeoutMs = GetBaseTimeoutMs();

                // Второй попытке даём больше времени, чтобы не повторить тот же тайм-аут.
                if (context.Attempt > 1)
                {
                    timeoutMs = timeoutMs * 1.5;
                }

                return TimeSpan.FromMilliseconds(Math.Min(timeoutMs, MaxTimeoutMs));
            }

            public RetryDecision OnResult(RequestObservation observation, Random random)
            {
                if (observation.Outcome == RequestOutcome.Success)
                {
                    // Только успешный ответ даёт нам измеренную задержку.
                    UpdateLatency(observation.Elapsed.TotalMilliseconds);
                    return RetryDecision.NoRetry();
                }

                if (observation.Attempt != 1 ||
                    (observation.Outcome != RequestOutcome.Timeout &&
                     observation.Outcome != RequestOutcome.Rejected &&
                     observation.Outcome != RequestOutcome.Unavailable))
                {
                    return RetryDecision.NoRetry();
                }

                double waitedMs = observation.Elapsed.TotalMilliseconds;

                // При тайм-ауте знаем лишь то, что этой попытке не хватило времени.
                // Поднимаем нижнюю границу, если действующий тайм-аут всё ещё мал.
                // Старый тайм-аут не разгонит границу повторно, если её уже подняли.
                if (observation.Outcome == RequestOutcome.Timeout && waitedMs + 1 >= GetBaseTimeoutMs())
                {
                    timeoutFloorMs = Math.Min(MaxTimeoutMs, waitedMs * 1.25);
                }

                // Не повторяем немедленно: исходная попытка всё ещё может нагружать сервер.
                // Разброс по времени разводит повторы, даже если исходные тайм-ауты совпали.
                double delayMs = Math.Max(25, Math.Min(500, waitedMs * 0.25));
                delayMs = delayMs * (0.75 + 0.5 * random.NextDouble());
                return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delayMs));
            }

            private double GetBaseTimeoutMs()
            {
                double estimateMs = StartTimeoutMs;

                if (hasMeasurement)
                {
                    // К среднему добавляем запас: при нестабильных ответах он больше.
                    estimateMs = averageMs + 4 * deviationMs;
                }

                estimateMs = Math.Max(estimateMs, timeoutFloorMs);
                return Math.Min(MaxTimeoutMs, estimateMs);
            }

            private void UpdateLatency(double elapsedMs)
            {
                if (!hasMeasurement)
                {
                    averageMs = elapsedMs;
                    deviationMs = elapsedMs / 2;
                    hasMeasurement = true;
                }
                else
                {
                    // Новые ответы правят оценку постепенно, не превращая один всплеск
                    // в постоянный тайм-аут. Отклонение считаем от прежнего среднего.
                    double differenceMs = Math.Abs(elapsedMs - averageMs);
                    deviationMs = deviationMs * 0.90 + differenceMs * 0.10;
                    averageMs = averageMs * 0.95 + elapsedMs * 0.05;
                }

                // После успешных ответов постепенно снимаем временный запас.
                timeoutFloorMs = Math.Max(MinTimeoutMs, timeoutFloorMs * 0.99);
            }
        }
    }
}
