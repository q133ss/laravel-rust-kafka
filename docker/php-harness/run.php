<?php declare(strict_types=1);

use FlixTech\AvroSerializer\Objects\RecordSerializer;
use FlixTech\SchemaRegistryApi\Registry\BlockingRegistry;
use FlixTech\SchemaRegistryApi\Registry\Cache\AvroObjectCacheAdapter;
use FlixTech\SchemaRegistryApi\Registry\CachedRegistry;
use FlixTech\SchemaRegistryApi\Registry\PromisingRegistry;
use GuzzleHttp\Client;
use Illuminate\Config\Repository;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use Junges\Kafka\Contracts\ConsumerMessage;
use Junges\Kafka\Contracts\MessageDeserializer;
use Junges\Kafka\Contracts\MessageSerializer;
use Junges\Kafka\Factory;
use Junges\Kafka\Message\Deserializers\AvroDeserializer;
use Junges\Kafka\Message\KafkaAvroSchema;
use Junges\Kafka\Message\Message;
use Junges\Kafka\Message\Registry\AvroSchemaRegistry;
use Junges\Kafka\Message\Serializers\AvroSerializer;
use Junges\Kafka\Providers\LaravelKafkaServiceProvider;

require __DIR__.'/vendor/autoload.php';

function check(bool $ok, string $reason): void
{
    if (!$ok) {
        throw new RuntimeException($reason);
    }
}

final class RawSerde implements MessageSerializer, MessageDeserializer
{
    public function serialize(\Junges\Kafka\Contracts\ProducerMessage $message): \Junges\Kafka\Contracts\ProducerMessage
    {
        return $message;
    }

    public function deserialize(ConsumerMessage $message): ConsumerMessage
    {
        return $message;
    }
}

[$script, $direction, $format, $topic] = array_pad($argv, 4, null);
$group = $argv[4] ?? 'php-'.bin2hex(random_bytes(6));
check(in_array($direction, ['publish', 'consume', 'register', 'publish-transaction', 'relay-dlq', 'inspect-dlq', 'fail-and-skip', 'fail-and-stop'], true), 'Invalid direction');
check(in_array($format, ['json', 'avro', 'raw'], true), 'Invalid format');
check(is_string($topic) && $topic !== '', 'Missing topic');

$app = new Application(__DIR__);
Facade::setFacadeApplication($app);
$defaults = require __DIR__.'/vendor/mateusjunges/laravel-kafka/config/kafka.php';
$app->instance('config', new Repository([
    'app' => ['env' => 'testing'],
    'kafka' => array_replace($defaults, [
        'brokers' => getenv('KAFKA_BROKERS') ?: 'kafka:29092',
        'consumer_group_id' => $group,
        'offset_reset' => 'earliest',
        'consumer_timeout_ms' => 1000,
        'cache_driver' => 'array',
    ]),
    'cache' => ['default' => 'array', 'stores' => ['array' => ['driver' => 'array']]],
]));
$app->singleton('cache', fn ($app) => new Illuminate\Cache\CacheManager($app));
$app->bind(Illuminate\Contracts\Debug\ExceptionHandler::class, Illuminate\Foundation\Exceptions\Handler::class);
$app->register(Illuminate\Bus\BusServiceProvider::class);
(new LaravelKafkaServiceProvider($app))->register();
$kafka = new Factory();

$body = ['id' => 42, 'name' => '注文/Событие'];
$key = "\x00\xff";
$serializer = null;
$deserializer = null;
if ($format === 'avro') {
    $http = new Client(['base_uri' => getenv('SCHEMA_REGISTRY_URL') ?: 'http://schema-registry:8081']);
    $client = new CachedRegistry(new BlockingRegistry(new PromisingRegistry($http)), new AvroObjectCacheAdapter());
    $registry = new AvroSchemaRegistry($client);
    $valueSubject = $topic.'-value';
    $keySubject = $topic.'-key';
    $registry->addBodySchemaMappingForTopic($topic, new KafkaAvroSchema($valueSubject));
    $registry->addKeySchemaMappingForTopic($topic, new KafkaAvroSchema($keySubject));
    if ($direction === 'register' || $direction === 'publish' || $direction === 'publish-transaction') {
        $client->register($valueSubject, AvroSchema::parse('{"type":"record","name":"Sale","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}'));
        $client->register($keySubject, AvroSchema::parse('{"type":"string"}'));
    }
    $recordSerializer = new RecordSerializer($client);
    $serializer = new AvroSerializer($registry, $recordSerializer);
    $deserializer = new AvroDeserializer($registry, $recordSerializer);
    $key = 'key/1';
} elseif ($format === 'raw') {
    $body = null;
    $serializer = $deserializer = new RawSerde();
}

if ($direction === 'register') {
    echo "registered\n";
    exit(0);
}

if ($direction === 'publish' || $direction === 'publish-transaction') {
    $record = Message::create($topic, 0)
        ->withBody($body)->withKey($key)
        ->withHeader('origin', 'cross-language');
    $builder = $kafka->publish()->onTopic($topic)
        ->withConfigOption('message.timeout.ms', 10000)
        ->withMessage($record);
    if ($serializer !== null) {
        $builder->usingSerializer($serializer);
    }
    if ($direction === 'publish-transaction') {
        $producer = $builder->withTransactionalId('tx-'.bin2hex(random_bytes(6)))->build();
        $producer->beginTransaction(15000);
        $producer->produce($record->withHeader('state', 'aborted'));
        $producer->abortTransaction(15000);
        $producer->beginTransaction(15000);
        $producer->produce($record->withHeader('state', 'committed'));
        $producer->commitTransaction(15000);
    } else {
        check($builder->send(), 'PHP producer did not flush');
    }
    echo "published\n";
    exit(0);
}

if ($direction === 'fail-and-skip' || $direction === 'fail-and-stop') {
    $stop = $direction === 'fail-and-stop';
    $caught = false;
    try {
        $kafka->consumer([$topic], "$topic-$direction")
            ->withMaxMessages(1)->withMaxTime(20)
            ->stopOnFailure($stop)
            ->withHandler(function (): void {
                throw new RuntimeException('intentional handler failure');
            })
            ->build()->consume();
    } catch (\Junges\Kafka\Exceptions\ConsumerException $error) {
        $caught = true;
    }
    check($caught === $stop, 'unexpected PHP consumer failure behavior');
    exit(0);
}

$received = false;
if ($direction === 'relay-dlq') {
    $sink = $argv[5] ?? null;
    check(is_string($sink) && $sink !== '', 'Missing DLQ destination');
    $kafka->consumer([$topic], $group)
        ->withMaxMessages(1)->withMaxTime(20)
        ->withDlq($sink)
        ->withHandler(function () use (&$received): void {
            $received = true;
            throw new \Junges\Kafka\Exceptions\ContextAwareException(
                ['trace' => 'cross-language-trace'], 'cross-language error', 42,
            );
        })
        ->build()->consume();
    check($received, 'PHP DLQ source did not receive a record');
    echo "forwarded\n";
    exit(0);
}
$builder = $kafka->consumer([$topic], $group)
    ->withMaxMessages(1)->withMaxTime(20)
    ->withOption('isolation.level', 'read_committed')
    ->withManualCommit()
    ->stopOnFailure()
    ->withHandler(function (ConsumerMessage $message) use (&$received, $body, $key, $argv, $direction): void {
        check($message->getKey() === $key, 'PHP consumer key differs');
        check(is_array($body) ? $message->getBody() == $body : $message->getBody() === $body, 'PHP consumer body differs');
        check(($message->getHeaders()['origin'] ?? null) === 'cross-language', 'PHP consumer header differs');
        if (($argv[5] ?? '') === 'transaction') {
            check(($message->getHeaders()['state'] ?? null) === 'committed', 'PHP consumer observed aborted data');
        }
        if ($direction === 'inspect-dlq') {
            $headers = $message->getHeaders();
            check(($headers['trace'] ?? null) === 'cross-language-trace', 'Missing DLQ context');
            check(($headers['kafka_throwable_code'] ?? null) === '42', 'Wrong DLQ error code');
            check(($headers['kafka_throwable_message'] ?? null) === 'cross-language error', 'Wrong DLQ error');
        }
        check($message->getMessageIdentifier() !== '', 'PHP consumer missing message ID');
        $received = true;
    });
if ($deserializer !== null) {
    $builder->usingDeserializer($deserializer);
}
$builder->build()->consume();
check($received, 'PHP consumer did not get a record');
echo "consumed\n";
