import pytest
import redis
from prometheus_client import CollectorRegistry
from testcontainers.redis import RedisContainer


@pytest.fixture(scope="module")
def redis_client():
    with RedisContainer() as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        client = redis.from_url(f"redis://{host}:{port}/0", decode_responses=True)
        yield client
        client.close()


@pytest.fixture
def metrics_registry() -> CollectorRegistry:
    """A fresh prometheus registry per test, so multiple component instances
    don't collide on Counter name registration."""
    return CollectorRegistry()
