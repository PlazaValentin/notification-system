.PHONY: up down logs ef-add-migration

up:
	docker compose up -d

down:
	docker compose down -v

logs:
	docker compose logs -f

# Migrations are applied automatically on Api startup (db.Database.MigrateAsync()).
# This target is only for authoring NEW migrations during development.
ef-add-migration:
	@if [ -z "$(name)" ]; then echo "usage: make ef-add-migration name=YourMigrationName"; exit 1; fi
	dotnet ef migrations add $(name) --project src/Notifications.Infra
