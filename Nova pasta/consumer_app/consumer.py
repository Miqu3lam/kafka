import os
import asyncio
import json
from aiokafka import AIOKafkaConsumer

# Configuração do ambiente
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "mensagens-fastapi")
KAFKA_GROUP_ID = "fastapi-consumer-group" # ID do grupo de consumidores

async def consume_messages():
    """
    Função principal do consumidor Kafka.
    """
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest" # Começa a ler desde o início se não houver offset salvo
    )

    await consumer.start()
    print(f"Consumidor Kafka iniciado no tópico '{KAFKA_TOPIC}'.")
    
    try:
        # Loop infinito para ler mensagens
        async for msg in consumer:
            # A mensagem é um objeto ConsumerRecord
            print("-" * 50)
            print(f"Tópico: {msg.topic}")
            print(f"Partição: {msg.partition}")
            print(f"Offset: {msg.offset}")
            
            # Decodifica o valor da mensagem
            mensagem_recebida = msg.value.decode('utf-8')
            
            try:
                # Tenta analisar como JSON para formatar a saída
                dados_json = json.loads(mensagem_recebida)
                print("Conteúdo Recebido (JSON):")
                print(json.dumps(dados_json, indent=4))
            except json.JSONDecodeError:
                # Se não for JSON, exibe como texto puro
                print(f"Conteúdo Recebido (Raw): {mensagem_recebida}")
            
            print("-" * 50)

    except asyncio.CancelledError:
        print("Consumidor encerrado por cancelamento.")
    finally:
        # Garante que o consumidor será fechado ao sair
        await consumer.stop()
        print("Conexão do consumidor Kafka fechada.")

if __name__ == "__main__":
    # Roda a função assíncrona do consumidor
    try:
        asyncio.run(consume_messages())
    except KeyboardInterrupt:
        print("\nAplicação Consumidora encerrada manualmente.")