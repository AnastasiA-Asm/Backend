from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from clients.kafka.settings import KAFKA_SERVER


def producer(**options):
    return AIOKafkaProducer(bootstrap_servers=KAFKA_SERVER, acks="all", **options)


def consumer(*topics, **options):
    return AIOKafkaConsumer(*topics, bootstrap_servers=KAFKA_SERVER, **options)
