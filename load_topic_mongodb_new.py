#chuyen tu consumer server den topic local
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pymongo.errors import BulkWriteError, DuplicateKeyError
from pymongo import MongoClient
import json
import time
import  threading
from dotenv import load_dotenv
import os
#doc du lieu tu topic server(consumer) và ghi vào topic(producer) trên local trong 2 phut


NUM_PARTITIONS = 3
REPLICATION_FACTOR = 3   # Docker local thường = 1
GROUP_ID = "test-consumer-group"

BATCH_SIZE = 10
FLUSH_INTERVAL = 60


load_dotenv()

# Kafka
BOOTSTRAP_SERVER = os.getenv("KAFKA_REMOTE_BOOTSTRAP")
BOOTSTRAP_LOCAL = os.getenv("KAFKA_LOCAL_BOOTSTRAP")
USERNAME_R = os.getenv("KAFKA_REMOTE_USERNAME")
PASSWORD_R = os.getenv("KAFKA_REMOTE_PASSWORD")
USERNAME_L = os.getenv("KAFKA_LOCAL_USERNAME")
PASSWORD_L = os.getenv("KAFKA_LOCAL_PASSWORD")

SOURCE_TOPIC = os.getenv("SOURCE_TOPIC")
TARGET_TOPIC = os.getenv("TARGET_TOPIC")

# Mongo
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION")
admin=None
def create_topic_local():
    admin = KafkaAdminClient(
    bootstrap_servers = BOOTSTRAP_LOCAL,
    security_protocol="SASL_PLAINTEXT",
    sasl_mechanism="PLAIN",
    sasl_plain_username=USERNAME_L,
    sasl_plain_password=PASSWORD_L,
    )

    topic = NewTopic(
        name=TARGET_TOPIC,
        num_partitions=NUM_PARTITIONS,
        replication_factor=REPLICATION_FACTOR
    )

    try:
        admin.create_topics([topic])
        print(f"✅ Topic '{TARGET_TOPIC}' created successfully")

    except TopicAlreadyExistsError:
        print(f"⚠️ Topic '{TARGET_TOPIC}' already exists")

    finally:
        admin.close()


def streaming_topicServer_to_topicLocal():
    start_time = time.time()
    last_flush = time.time()
    buffer = []

    consumer = KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVER ,
        group_id="remote-to-local-group",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME_R,
        sasl_plain_password=PASSWORD_R,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_LOCAL ,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME_L,
        sasl_plain_password=PASSWORD_L,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms = 100,  # ⏳ chờ gom batch
        batch_size = 32768,  # 📦 32KB
        acks = 1  # giảm latency
    )

    print("Streaming REMOTE → LOCAL started")

    try:
        for msg in consumer:
            processed = {
                **msg.value,
                "processed_at": time.time()
            }
            buffer.append(processed)

            if len(buffer) >= BATCH_SIZE or time.time() - last_flush >= FLUSH_INTERVAL:
                for item in buffer:
                    producer.send(TARGET_TOPIC, value=item)

                print(f"📤 Sent {len(buffer)} records to local topic")

                buffer.clear()
                last_flush = time.time()

    finally:
        producer.flush()
        consumer.close()
        producer.close()
        print("Remote → Local streaming stopped")


def load_topicLocal_to_mongodb():
    mongo_client = MongoClient(MONGO_URI)
    collection = mongo_client[DB_NAME][COLLECTION_NAME]

    consumer = KafkaConsumer(
        TARGET_TOPIC,
        bootstrap_servers=BOOTSTRAP_LOCAL,
        group_id="local-to-mongo-group",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME_L,
        sasl_plain_password=PASSWORD_L,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    buffer = []
    last_flush = time.time()

    print("Streaming LOCAL → MongoDB started")

    try:
        for msg in consumer:
            doc = msg.value

            if "_id" not in doc:
                print("Missing _id, skip")
                continue

            buffer.append(doc)

            # điều kiện flush
            if len(buffer) >= BATCH_SIZE or time.time() - last_flush >= FLUSH_INTERVAL:
                try:
                    collection.insert_many(buffer, ordered=False)
                    print(f"📥 Inserted {len(buffer)} docs into MongoDB")
                except BulkWriteError as e:
                    print(f"⚠️ Bulk write error: {e.details}")
                finally:
                    buffer.clear()
                    last_flush = time.time()

    finally:
        # flush data còn lại
        if buffer:
            try:
                collection.insert_many(buffer, ordered=False)
                print(f"📥 Final insert {len(buffer)} docs")
            except BulkWriteError:
                pass

        consumer.close()
        mongo_client.close()
        print("Local → MongoDB stopped")


if __name__ == "__main__":
    create_topic_local()
    t1 = threading.Thread(
        target=streaming_topicServer_to_topicLocal,
        name="RemoteToLocalThread"
    )

    t2 = threading.Thread(
        target=load_topicLocal_to_mongodb,
        name="LocalToMongoThread"
    )

    t1.start()
    t2.start()

    t1.join()
    t2.join()


