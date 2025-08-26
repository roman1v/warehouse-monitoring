# Warehouse Monitoring System

A reactive Spring Boot application that monitors sensors in warehouses using RabbitMQ Streams.

## Features

- Receives sensors datas via UDP from multiple warehouse sensors or multiple warehouses
- Streams data through RabbitMQ Streams with offset tracking so the app automatically resumes from last processed message after restart
- Triggers alarms when sensor values exceed configured thresholds - so far just logging Alarm Message

## Quick Start

```bash
# Start RabbitMQ and run application
make run

# Send test sensor data
echo -n "sensor_id=t1;value=36" | nc -u -w1 127.0.0.1 3344
echo -n "sensor_id=h1;value=51" | nc -u -w1 127.0.0.1 3355

# Send a lot of test sensor data
nping --udp 127.0.0.1 -p 3344 \
  --data-string 'sensor_id=t1;value=38' \
  --rate 200000 -c 10000000 --unprivileged -q

# View app logs
make logs

# Stop app
make stop
```

## Configuration

Sensor thresholds are configured in `application.yml`:
- Temperature sensor (t1): threshold 35°C
- Humidity sensor (h1): threshold 50%
