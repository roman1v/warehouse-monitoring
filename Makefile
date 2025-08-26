.PHONY: run stop docker-up stop logs

run: docker-up
	@echo "Starting application..."
	./gradlew bootRun

docker-up:
	@echo "Starting Docker services..."
	docker-compose up -d
	@echo "Waiting for RabbitMQ to be ready..."
	@sleep 5

stop:
	@echo "Stopping Docker services..."
	docker-compose down

logs:
	docker-compose logs -f
