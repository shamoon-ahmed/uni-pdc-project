def count_primes(limit: int) -> int:
    if limit < 2:
        return 0
    sieve = bytearray([1]) * (limit + 1)
    sieve[0] = sieve[1] = 0
    for i in range(2, int(limit ** 0.5) + 1):
        if sieve[i]:
            sieve[i * i : limit + 1 : i] = bytearray(len(range(i * i, limit + 1, i)))
    return sum(sieve)


def fibonacci(n: int) -> int:
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    acc = 0
    for i in range(min(n * 800, 8_000_000)):
        acc += (i * 7) % 13
    return a


def range_sum(n: int) -> int:
    total = 0
    for i in range(1, n + 1):
        total += i
    return total


def execute_task(task_type: str, payload: int):
    if not isinstance(payload, int) or isinstance(payload, bool):
        raise ValueError("Payload must be an integer.")

    if task_type == "prime_count":
        if payload < 0 or payload > 5_000_000:
            raise ValueError("prime_count limit must be between 0 and 5,000,000.")
        return count_primes(payload)

    if task_type == "fibonacci":
        if payload < 0 or payload > 50_000:
            raise ValueError("fibonacci n must be between 0 and 50,000.")
        return fibonacci(payload)

    if task_type == "range_sum":
        if payload < 0 or payload > 50_000_000:
            raise ValueError("range_sum n must be between 0 and 50,000,000.")
        return range_sum(payload)

    raise ValueError(f"Unsupported task_type: {task_type}")