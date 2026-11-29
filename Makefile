.PHONY: up down logs seed test load

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f api consumer celery-worker

seed:
	python3 scripts/seed_demo.py

test:
	cd backend && python3 -m unittest discover -s tests -v

load:
	python3 scripts/load_test.py --rate 1000 --duration 30
