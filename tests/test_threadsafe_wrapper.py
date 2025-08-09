import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import asyncio
import threading
import time
import pytest
from unittest.mock import MagicMock, patch, AsyncMock

from rabbitmq_client import ThreadSafeRabbitMQWrapper

def test_threadsafe_wrapper_initialization():
    """
    Tests that the ThreadSafeRabbitMQWrapper is initialized with the correct attributes.
    """
    wrapper = ThreadSafeRabbitMQWrapper(
        amqp_url="amqp://test:test@localhost/",
        reconnect_interval=5,
        max_reconnect_attempts=10,
        prefetch_count=50,
        consumer_queue_name="my_queue",
        publisher_exchange_name="my_exchange"
    )
    assert wrapper.amqp_url == "amqp://test:test@localhost/"
    assert wrapper.reconnect_interval == 5
    assert wrapper.max_reconnect_attempts == 10
    assert wrapper.prefetch_count == 50
    assert wrapper.consumer_queue_name == "my_queue"
    assert wrapper.publisher_exchange_name == "my_exchange"
    assert wrapper.publish_queue is not None
    assert wrapper.incoming_messages_queue is not None

@patch('rabbitmq_client.RabbitMQClient')
def test_start_and_stop(MockRabbitMQClient):
    """
    Tests the start and stop methods of the wrapper.
    """
    # Arrange
    mock_client_instance = MockRabbitMQClient.return_value
    mock_client_instance.connect = AsyncMock()
    mock_client_instance.close = AsyncMock()

    wrapper = ThreadSafeRabbitMQWrapper(amqp_url="amqp://mock/url")

    # Act
    wrapper.start()
    time.sleep(0.1) # Give the thread time to start

    # Assert
    assert wrapper._thread.is_alive()
    MockRabbitMQClient.assert_called_once()
    mock_client_instance.connect.assert_called_once()

    # Act
    wrapper.stop()
    time.sleep(0.1) # Give the thread time to stop

    # Assert
    assert not wrapper._thread.is_alive()
    mock_client_instance.close.assert_called_once()


@patch('rabbitmq_client.RabbitMQClient')
def test_publish_message(MockRabbitMQClient):
    """
    Tests that publish_message puts a message on the publish_queue.
    """
    # Arrange
    wrapper = ThreadSafeRabbitMQWrapper(amqp_url="amqp://mock/url")

    # Act
    wrapper.publish_message("test_message", "test_routing_key")

    # Assert
    assert not wrapper.publish_queue.empty()
    queued_item = wrapper.publish_queue.get_nowait()
    assert queued_item["message"] == "test_message"
    assert queued_item["routing_key"] == "test_routing_key"

@patch('rabbitmq_client.RabbitMQClient')
def test_publish_celery_task(MockRabbitMQClient):
    """
    Tests that publish_celery_task puts a task on the publish_queue.
    """
    # Arrange
    wrapper = ThreadSafeRabbitMQWrapper(amqp_url="amqp://mock/url")
    task_name = "test.task"
    args = [1, 2]
    kwargs = {"a": "b"}

    # Act
    wrapper.publish_celery_task(task_name, args=args, kwargs=kwargs)

    # Assert
    assert not wrapper.publish_queue.empty()
    queued_item = wrapper.publish_queue.get_nowait()
    assert queued_item["type"] == "celery_task"
    assert queued_item["task_name"] == task_name
    assert queued_item["args"] == args
    assert queued_item["kwargs"] == kwargs

def test_get_consumed_message():
    """
    Tests that get_consumed_message retrieves a message from the incoming_messages_queue.
    """
    # Arrange
    wrapper = ThreadSafeRabbitMQWrapper(amqp_url="amqp://mock/url")
    test_message = {"body": "consumed_message", "routing_key": "consumed_key"}
    wrapper.incoming_messages_queue.put(test_message)

    # Act
    consumed_message = wrapper.get_consumed_message(timeout=0.1)

    # Assert
    assert consumed_message == test_message
    assert wrapper.incoming_messages_queue.empty()
