# Retries and failures

The consumer's retry limit counts additional attempts, with one initial attempt. A retry reruns the middleware pipeline. A predicate can filter eligible errors, and a shutdown request interrupts the wait before a retry. The separate `RetryableHandler` wrapper uses the PHP defaults of six retries starting at one second with exponential backoff.

After retries, `Handler::failed` receives the original message and failure. Successful recovery suppresses DLQ production. Otherwise a configured DLQ receives raw bytes, the handler-selected key, original headers and throwable metadata. `HandlerError::with_context` adds structured headers. The producer uses `acks=all` and awaits confirmation before committing the source. When forwarding fails, the consumer returns an error and leaves that record's source offset alone.

Default processing advances offsets for unhandled failures when neither a DLQ nor a stop policy applies. `stop_on_failure` returns the failure without advancing its offset. An application that manually commits a record before returning a processing failure has already advanced that record.

With batch commits, already processed offsets are flushed before a failure return. The failed record itself is not added to the batch, so a restart resumes at the failed record rather than replaying the whole batch.
