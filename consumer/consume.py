"""Чтение CDC-событий Debezium из Kafka и вывод в терминал.

Скрипт простой: подключается к Kafka, читает два топика с начала
и печатает операцию (INSERT/UPDATE/DELETE/READ), старые и новые данные.

Запуск (из папки consumer):
    py consume.py

Другой адрес Kafka можно передать переменной окружения:
    $env:KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9094"
"""

import json
import os
import sys

from kafka import KafkaConsumer

TOPICS = [
    "customers.public.users",
    "customers.public.orders",
]
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9094")

OP_NAMES = {
    "c": "INSERT — создание записи",
    "u": "UPDATE — изменение записи",
    "d": "DELETE — удаление записи",
    "r": "READ — строка из начального снимка",
    "t": "TRUNCATE — очистка таблицы",
}


def load_json(raw_value):
    """Превращает байты Kafka в Python-объект. None означает tombstone."""
    if raw_value is None:
        return None
    return json.loads(raw_value.decode("utf-8"))


def main():
    # Сразу выводим каждую строку в терминал, даже если вывод перенаправлен в файл.
    sys.stdout.reconfigure(line_buffering=True)

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",  # читать с самого начала топиков
        enable_auto_commit=False,      # не сохранять позицию чтения
        group_id=None,                 # каждый запуск читает топики заново
    )

    print(f"Подключение к Kafka: {BOOTSTRAP_SERVERS}")
    print("Читаемые топики: " + ", ".join(TOPICS))
    print("Ожидание сообщений. Для выхода нажмите Ctrl+C.")
    print()

    try:
        for message in consumer:
            # Байты Kafka превращаем в Python-словарь вручную.
            # None означает tombstone — служебное сообщение после удаления.
            if message.value is None:
                print(f"[{message.topic}] tombstone (пустое значение), offset={message.offset}")
                continue

            event = load_json(message.value)

            # Если в Kafka всё же включены схемы, достаём полезную часть из payload.
            if "payload" in event and isinstance(event["payload"], dict):
                event = event["payload"]

            source = event.get("source", {})
            operation = event.get("op", "?")
            before = event.get("before")
            after = event.get("after")

            print("=" * 78)
            print(f"Топик:     {message.topic}")
            print(f"Partition: {message.partition}, offset: {message.offset}")
            print(f"Таблица:   {source.get('schema', '?')}.{source.get('table', '?')}")
            print(f"Операция:  {OP_NAMES.get(operation, 'неизвестная операция')} (op={operation})")

            if before is not None:
                print("Было:      " + json.dumps(before, ensure_ascii=False))
            if after is not None:
                print("Стало:     " + json.dumps(after, ensure_ascii=False))
            print()

    except KeyboardInterrupt:
        print("\nЧтение остановлено пользователем.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
