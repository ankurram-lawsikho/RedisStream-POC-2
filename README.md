# Redis Streams Event Processing System

A scalable and fault-tolerant event-driven system built with Redis Streams and Consumer Groups using Express.js.

## Features

- **Event Production**: Generate and publish events to Redis streams
- **Consumer Groups**: Multiple consumers can process events in parallel
- **Fault Tolerance**: Automatic retry mechanism with exponential backoff
- **Dead Letter Queue**: Failed messages after max retries are moved to DLQ
- **Monitoring**: Real-time monitoring of streams, consumers, and processing stats
- **REST API**: Complete API for controlling producers and consumers
- **Graceful Shutdown**: Proper cleanup on application termination

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Event         │    │   Redis         │    │   Event         │
│   Producer      │───▶│   Stream        │───▶│   Consumer      │
│                 │    │                 │    │   Group         │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │                        │
                                ▼                        ▼
                       ┌─────────────────┐    ┌─────────────────┐
                       │   Retry         │    │   Dead Letter   │
                       │   Stream        │    │   Queue         │
                       └─────────────────┘    └─────────────────┘
```

## Prerequisites

- Node.js (v14 or higher)
- Redis Server (v5.0 or higher)
- npm or yarn

## Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd redisStream-POC-2
```

2. Install dependencies:
```bash
npm install
```

3. Create logs directory:
```bash
mkdir logs
```

4. Start Redis server:
```bash
# Using Docker
docker run -d --name redis -p 6379:6379 redis:latest

# Or install Redis locally and start the service
```

## Configuration

Create a `.env` file in the root directory:

```env
# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=
REDIS_DB=0

# Application Configuration
PORT=3000
STREAM_NAME=events:stream
CONSUMER_GROUP_NAME=event-processors
CONSUMER_NAME=consumer-1

# Logging
LOG_LEVEL=info
```

## Usage

### 1. Start the API Server

```bash
npm start
# or for development
npm run dev
```

The server will start on `http://localhost:3000`

### 2. Start Event Producer

```bash
# Start producer as a standalone service
npm run producer

# Or use the API to control producer
curl -X POST http://localhost:3000/api/producer/start
```

### 3. Start Event Consumers

```bash
# Start consumer as a standalone service
npm run consumer

# Or use the API to start multiple consumers
curl -X POST http://localhost:3000/api/consumer/start -H "Content-Type: application/json" -d '{"name": "consumer-1", "interval": 1000}'
curl -X POST http://localhost:3000/api/consumer/start -H "Content-Type: application/json" -d '{"name": "consumer-2", "interval": 1000}'
```

## API Endpoints

### Health Check
- `GET /health` - Check system health

### Producer Control
- `POST /api/producer/start` - Start continuous event production
- `POST /api/producer/stop` - Stop event production
- `POST /api/producer/event` - Produce a single event
- `POST /api/producer/bulk` - Produce multiple events

### Consumer Control
- `POST /api/consumer/start` - Start a new consumer
- `POST /api/consumer/stop` - Stop a specific consumer
- `GET /api/consumers` - Get all consumer statistics

### Monitoring
- `GET /api/stream/info` - Get stream information
- `GET /api/stream/groups` - Get consumer group information
- `GET /api/stream/pending` - Get pending messages
- `GET /api/dashboard` - Get complete system dashboard

## Example API Usage

### Start Producer
```bash
curl -X POST http://localhost:3000/api/producer/start \
  -H "Content-Type: application/json" \
  -d '{"interval": 2000}'
```

### Start Consumer
```bash
curl -X POST http://localhost:3000/api/consumer/start \
  -H "Content-Type: application/json" \
  -d '{"name": "worker-1", "interval": 1000}'
```

### Produce Single Event
```bash
curl -X POST http://localhost:3000/api/producer/event \
  -H "Content-Type: application/json" \
  -d '{
    "event": {
      "id": "custom-event-1",
      "type": "user_action",
      "priority": "high",
      "data": {
        "userId": 123,
        "action": "login"
      }
    }
  }'
```

### Get Dashboard
```bash
curl http://localhost:3000/api/dashboard
```

## Event Structure

Events follow this structure:

```json
{
  "id": "unique-event-id",
  "type": "user_action|system_event|data_update|notification|error_log",
  "priority": "low|medium|high|critical",
  "timestamp": "2024-01-01T00:00:00.000Z",
  "data": {
    "userId": 123,
    "action": "specific_action",
    "metadata": {
      "source": "producer-service",
      "version": "1.0.0",
      "environment": "development"
    }
  },
  "processingTime": 1500
}
```

## Error Handling

The system includes comprehensive error handling:

1. **Retry Mechanism**: Failed messages are retried with exponential backoff
2. **Dead Letter Queue**: Messages that exceed max retries are moved to DLQ
3. **Graceful Shutdown**: Proper cleanup on application termination
4. **Connection Resilience**: Automatic reconnection to Redis

## Monitoring

### Logs
- Application logs: `logs/combined.log`
- Error logs: `logs/error.log`
- Console output with colored formatting

### Metrics
- Events processed per consumer
- Error rates
- Processing times
- Stream length and consumer group status

## Scaling

### Horizontal Scaling
- Add more consumer instances to increase processing capacity
- Each consumer can process events independently
- Consumer groups ensure load balancing

### Vertical Scaling
- Increase Redis memory for larger streams
- Tune consumer batch sizes and intervals
- Optimize processing logic

## Testing

### Load Testing
```bash
# Start multiple consumers
for i in {1..5}; do
  curl -X POST http://localhost:3000/api/consumer/start \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"consumer-$i\", \"interval\": 500}"
done

# Start producer with high frequency
curl -X POST http://localhost:3000/api/producer/start \
  -H "Content-Type: application/json" \
  -d '{"interval": 100}'
```

### Monitoring During Load
```bash
# Watch dashboard
watch -n 1 'curl -s http://localhost:3000/api/dashboard | jq'
```

## Troubleshooting

### Common Issues

1. **Redis Connection Failed**
   - Ensure Redis server is running
   - Check connection parameters in `.env`
   - Verify network connectivity

2. **Consumer Not Processing**
   - Check consumer group exists
   - Verify stream has messages
   - Check consumer logs for errors

3. **High Memory Usage**
   - Monitor stream length
   - Implement stream trimming
   - Check for stuck consumers

### Debug Commands

```bash
# Check Redis streams
redis-cli XINFO STREAM events:stream

# Check consumer groups
redis-cli XINFO GROUPS events:stream

# Check pending messages
redis-cli XPENDING events:stream event-processors
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

MIT License - see LICENSE file for details

## Support

For issues and questions:
- Create an issue in the repository
- Check the troubleshooting section
- Review Redis Streams documentation
