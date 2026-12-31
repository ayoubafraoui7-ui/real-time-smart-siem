
from flink.exact_counter import ExactCounter


def test_failed_login():

    counter = ExactCounter()

    event = {
        "source_ip": "192.168.1.25",
        "status": "FAILED"
    }

    counter.update(event)

    assert counter.estimate("192.168.1.25") == 1


def test_successful_login():

    counter = ExactCounter()

    event = {
        "source_ip": "192.168.1.25",
        "status": "SUCCESS"
    }

    counter.update(event)

    assert counter.estimate("192.168.1.25") == 0


def test_multiple_failures():

    counter = ExactCounter()

    for _ in range(5):

        counter.update({
            "source_ip": "192.168.1.25",
            "status": "FAILED"
        })

    assert counter.estimate("192.168.1.25") == 5


def test_unknown_ip():

    counter = ExactCounter()

    assert counter.estimate("192.168.1.99") == 0


def test_unique_ips():

    counter = ExactCounter()

    counter.update({
        "source_ip": "192.168.1.10",
        "status": "SUCCESS"
    })

    counter.update({
        "source_ip": "192.168.1.25",
        "status": "FAILED"
    })

    assert counter.get_statistics()["unique_ips"] == 2


def test_reset():

    counter = ExactCounter()

    counter.update({
        "source_ip": "192.168.1.25",
        "status": "FAILED"
    })

    counter.reset()

    assert counter.estimate("192.168.1.25") == 0
    assert counter.total_events == 0
