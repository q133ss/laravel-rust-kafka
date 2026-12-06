# Transactions

Use a distinct `transactional.id` for each live producer instance. Reuse its session for multiple transactions. `begin_transaction` initializes broker transaction state and starts a transaction. Produce all transaction records, then commit or abort. A `read_committed` consumer sees committed records and skips aborted records.

The package propagates retriable, abort-required, and fatal classifications from librdkafka. Retry or abort explicitly as appropriate to the error. A producer transaction operates on produced records. There is currently no API for attaching a consumer group's offsets to that transaction.
