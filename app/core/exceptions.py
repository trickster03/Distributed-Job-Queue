class TaskQueueError(Exception):

    def __init__(self, message: str, trace_id: str | None = None):
        self.message = message
        self.trace_id = trace_id
        super().__init__(message)


class RateLimitExceededError(TaskQueueError):
    pass


class ConcurrencyLimitExceededError(TaskQueueError):
    pass


class JobNotFoundError(TaskQueueError):
    pass


class JobProcessingError(TaskQueueError):
    pass


class RedisConnectionError(TaskQueueError):
    pass


class InvalidPayloadError(TaskQueueError):
    pass
