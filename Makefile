# Atalhos para quem tem make (Linux/Mac). No Windows, use direto os comandos do docker-compose.yml.
RUN = docker compose run --rm app

.PHONY: build tudo testes pipeline reprocessar consultar plano breaker dimensionamento limpar pacote shell terraform

build:       ; docker compose build
tudo:        ; $(RUN) tudo
testes:      ; $(RUN) testes
pipeline:    ; $(RUN) pipeline
reprocessar: ; $(RUN) reprocessar
consultar:   ; $(RUN) consultar
plano:       ; $(RUN) plano
breaker:     ; $(RUN) breaker
dimensionamento: ; $(RUN) dimensionamento
limpar:      ; $(RUN) limpar
pacote:      ; $(RUN) pacote
shell:       ; $(RUN) shell
terraform:   ; docker compose --profile infra run --rm terraform
