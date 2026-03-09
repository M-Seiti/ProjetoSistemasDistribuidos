# ProjetoSistemasDistribuidos

# Micromundo Distribuído com Kafka

Projeto de Sistemas Distribuídos com:
- cliente-servidor via sockets TCP
- relógio de Lamport
- exclusão mútua distribuída
- eleição de líder
- integração com Apache Kafka

## Como executar

```bash
docker compose up -d
python consumer_logs.py
python server.py
python client.py
