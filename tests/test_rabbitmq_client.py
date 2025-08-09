import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import asyncio
import json
import uuid
import docker
import pytest
import pytest_asyncio
from aio_pika import ExchangeType
from aio_pika.abc import AbstractIncomingMessage
from rabbitmq_client import RabbitMQClient

# --- Configuration ---
RABBITMQ_IMAGE = "rabbitmq:3.11-management"
AMQP_URL = "amqp://guest:guest@localhost:5672/"
# Using a unique name for the test exchange to avoid conflicts
TEST_EXCHANGE = f"test_exchange_{uuid.uuid4().hex}"
TEST_QUEUE = "test_queue"
TEST_ROUTING_KEY = "test.key"
CELERY_EXCHANGE = "celery_test_exchange"
CELERY_ROUTING_KEY = "celery_test"

# --- Docker Fixture for RabbitMQ ---

@pytest.fixture(scope="session")
def rabbitmq_container():
    """
    Starts and stops a RabbitMQ container for the test session.
    Yields the container object.
    """
    client = docker.from_env()
    try:
        container = client.containers.run(
            RABBITMQ_IMAGE,
            ports={"5672/tcp": 5672},
            detach=True,
            remove=True,
            environment={"RABBITMQ_DEFAULT_USER": "guest", "RABBITMQ_DEFAULT_PASS": "guest"}
        )
        # Wait for RabbitMQ to be ready
        # A simple sleep is often sufficient for local testing
        print("Waiting for RabbitMQ container to start...")
        asyncio.run(asyncio.sleep(10))
        print("RabbitMQ container started.")
        yield container
    finally:
        print("Stopping RabbitMQ container...")
        if 'container' in locals():
            container.stop()
        print("RabbitMQ container stopped.")

# --- Async Fixture for RabbitMQClient ---

@pytest_asyncio.fixture
async def rabbitmq_client(rabbitmq_container):
    """
    Provides a connected RabbitMQClient instance for each test.
    Cleans up the connection afterward.
    """
    client = RabbitMQClient(
        amqp_url=AMQP_URL,
        publisher_exchange_name=TEST_EXCHANGE,
        publisher_exchange_type=ExchangeType.TOPIC,
        celery_publish_exchange=CELERY_EXCHANGE,
        celery_publish_routing_key=CELERY_ROUTING_KEY
    )
    await client.connect()
    yield client
    await client.close()

# --- Test Cases ---

def test_rabbitmq_client_initialization():
    """
    Tests that the RabbitMQClient is initialized with the correct attributes.
    """
    client = RabbitMQClient(
        amqp_url="amqp://test:test@localhost/",
        reconnect_interval=5,
        max_reconnect_attempts=10,
        prefetch_count=50,
        consumer_queue_name="my_queue",
        publisher_exchange_name="my_exchange"
    )
    assert client.amqp_url == "amqp://test:test@localhost/"
    assert client.reconnect_interval == 5
    assert client.max_reconnect_attempts == 10
    assert client.prefetch_count == 50
    assert client.consumer_queue_name == "my_queue"
    assert client.publisher_exchange_name == "my_exchange"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_connect_and_close(rabbitmq_container):
    """
    Tests if the client can connect to RabbitMQ and close the connection.
    """
    client = RabbitMQClient(amqp_url=AMQP_URL)
    await client.connect()
    assert client.is_connected
    await client.close()
    assert not client.is_connected

@pytest.mark.integration
@pytest.mark.asyncio
async def test_publish_and_consume_message(rabbitmq_client):
    """
    Tests basic message publishing and consuming.
    """
    # Setup consumer
    consumer_client = RabbitMQClient(
        amqp_url=AMQP_URL,
        consumer_queue_name=TEST_QUEUE,
        consumer_exchange_name=TEST_EXCHANGE,
        consumer_routing_key=TEST_ROUTING_KEY
    )
    await consumer_client.connect()

    received_message = None
    async def message_callback(message: AbstractIncomingMessage):
        nonlocal received_message
        received_message = message.body.decode()
        await message.ack()

    await consumer_client.start_consuming(message_callback)

    # Publish a message
    message_body = "Hello, RabbitMQ!"
    await rabbitmq_client.publish(message_body.encode(), TEST_ROUTING_KEY)

    # Wait for the message to be consumed
    await asyncio.sleep(1)

    assert received_message == message_body

    await consumer_client.close()

@pytest.mark.integration
@pytest.mark.asyncio
async def test_dlx_and_retry_mechanism(rabbitmq_client):
    """
    Tests the DLX and retry mechanism for a consumer.
    A message that fails processing should be retried and then sent to the DLQ.
    """
    dlx_consumer_queue = f"{TEST_QUEUE}_dlx"
    # Setup a consumer that will fail processing
    failing_consumer = RabbitMQClient(
        amqp_url=AMQP_URL,
        consumer_queue_name=dlx_consumer_queue,
        consumer_exchange_name=TEST_EXCHANGE,
        consumer_routing_key="dlx.test",
        use_dlx_for_consume=True
    )
    failing_consumer.max_retries = 2
    failing_consumer.retry_delay_ms = 100  # Short delay for testing

    await failing_consumer.connect()

    processing_attempts = 0
    async def failing_message_callback(message: AbstractIncomingMessage):
        nonlocal processing_attempts
        processing_attempts += 1
        raise ValueError("Simulating processing failure")

    await failing_consumer.start_consuming(failing_message_callback)

    # Publish a message that will fail
    message_body = "This message will fail"
    await rabbitmq_client.publish(message_body.encode(), "dlx.test")

    # Wait for retries to occur
    await asyncio.sleep(2)

    # Check that the message was processed multiple times (original + retries)
    assert processing_attempts == failing_consumer.max_retries + 1

    # Now, check if the message is in the DLQ
    dlq_queue_name = f"{dlx_consumer_queue}.dlq"
    dlq_client = RabbitMQClient(amqp_url=AMQP_URL)
    await dlq_client.connect()

    # Use get to check the queue without consuming
    dlq_message = await dlq_client.channel.get(dlq_queue_name, no_ack=True)

    assert dlq_message is not None
    assert dlq_message.body.decode() == message_body

    await failing_consumer.close()
    await dlq_client.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_publish_celery_task(rabbitmq_client):
    """
    Tests publishing a Celery-compatible task.
    We'll consume the message and verify its structure.
    """
    # Setup a consumer for the celery queue
    celery_consumer = RabbitMQClient(
        amqp_url=AMQP_URL,
        consumer_queue_name=CELERY_ROUTING_KEY, # In Celery, queue name often matches routing key
        consumer_exchange_name=CELERY_EXCHANGE,
        consumer_routing_key=CELERY_ROUTING_KEY,
        use_dlx_for_consume=False # Disable DLX for this simple test
    )
    await celery_consumer.connect()

    received_message_info = {}
    async def celery_callback(message: AbstractIncomingMessage):
        nonlocal received_message_info
        received_message_info['body'] = json.loads(message.body.decode())
        received_message_info['headers'] = message.headers
        await message.ack()

    await celery_consumer.start_consuming(celery_callback)

    # Publish a celery task
    task_name = "my_celery_app.tasks.add"
    args = [2, 2]
    kwargs = {"debug": True}
    await rabbitmq_client.publish_celery_task(task_name, args=args, kwargs=kwargs)

    # Wait for the message
    await asyncio.sleep(1)

    assert received_message_info is not None
    assert received_message_info['body'][0] == args
    assert received_message_info['body'][1] == kwargs
    assert received_message_info['headers']['task'] == task_name
    assert "id" in received_message_info['headers']

    await celery_consumer.close()
