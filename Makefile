.PHONY: up down migrate test test-failure experiments typecheck

up:
	docker compose up -d --wait

down:
	docker compose down -v

migrate:
	npm run migrate

typecheck:
	npm run typecheck

test: up
	npm test

# Generates results/crash-matrix.md
test-failure: up
	npm run test:failure

experiments: up
	npm run exp:load
	npm run exp:polling
	npm run exp:fairness
	npm run exp:ordering
	npm run exp:idempotency
	npm run exp:wal
