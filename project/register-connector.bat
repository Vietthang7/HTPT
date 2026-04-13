@echo off
echo Waiting for Debezium Connect to be ready...

:WAIT_LOOP
curl -s http://localhost:8083/connectors >nul 2>&1
if %errorlevel% neq 0 (
    timeout /t 2 /nobreak >nul
    goto WAIT_LOOP
)

echo Debezium Connect is ready!
echo.
echo Registering Outbox Connector...

curl -X POST http://localhost:8083/connectors ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"outbox-connector\",\"config\":{\"connector.class\":\"io.debezium.connector.postgresql.PostgresConnector\",\"database.hostname\":\"booking_postgres\",\"database.port\":\"5432\",\"database.user\":\"postgres\",\"database.password\":\"password\",\"database.dbname\":\"booking_db\",\"database.server.name\":\"booking\",\"topic.prefix\":\"booking\",\"table.include.list\":\"public.OutboxEvent\",\"transforms\":\"outbox\",\"transforms.outbox.type\":\"io.debezium.transforms.outbox.EventRouter\",\"transforms.outbox.table.field.event.id\":\"id\",\"transforms.outbox.table.field.event.key\":\"aggregateId\",\"transforms.outbox.table.field.event.type\":\"eventType\",\"transforms.outbox.table.field.event.payload\":\"payload\",\"transforms.outbox.table.field.event.payload.id\":\"aggregateId\",\"transforms.outbox.route.by.field\":\"aggregateType\",\"transforms.outbox.route.topic.replacement\":\"outbox.event.booking-events\",\"transforms.outbox.table.fields.additional.placement\":\"aggregateType:header,eventType:header\",\"plugin.name\":\"pgoutput\",\"slot.name\":\"outbox_slot\",\"publication.name\":\"outbox_publication\",\"schema.history.internal.kafka.bootstrap.servers\":\"kafka:9092\",\"schema.history.internal.kafka.topic\":\"schema-changes.booking\"}}"

echo.
echo Done! Outbox Connector registered.
pause
