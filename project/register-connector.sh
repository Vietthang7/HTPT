#!/bin/bash
# Đợi Debezium Connect sẵn sàng
echo "Waiting for Debezium Connect to be ready..."
until curl -s http://localhost:8083/connectors > /dev/null 2>&1; do
  sleep 2
done
echo "Debezium Connect is ready!"

# Đăng ký Outbox Connector cho booking_db
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "outbox-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "booking_postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "database.password": "password",
      "database.dbname": "booking_db",
      "database.server.name": "booking",
      "topic.prefix": "booking",
      "table.include.list": "public.OutboxEvent",
      "transforms": "outbox",
      "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
      "transforms.outbox.table.field.event.id": "id",
      "transforms.outbox.table.field.event.key": "aggregateId",
      "transforms.outbox.table.field.event.type": "eventType",
      "transforms.outbox.table.field.event.payload": "payload",
      "transforms.outbox.table.field.event.payload.id": "aggregateId",
      "transforms.outbox.route.by.field": "aggregateType",
      "transforms.outbox.route.topic.replacement": "outbox.event.booking-events",
      "transforms.outbox.table.fields.additional.placement": "aggregateType:header,eventType:header",
      "plugin.name": "pgoutput",
      "slot.name": "outbox_slot",
      "publication.name": "outbox_publication",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
      "schema.history.internal.kafka.topic": "schema-changes.booking"
    }
  }'

echo ""
echo "✅ Outbox Connector registered successfully!"
