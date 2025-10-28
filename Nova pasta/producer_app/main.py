import os
import json
from fastapi import FastAPI, Body
from pydantic import BaseModel
from aiokafka import AIOKafkaProducer

# Configuração do ambiente
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "mensagens-fastapi")

# Modelo de dados da mensagem
class Mensagem(BaseModel):
    nome: str
    texto: str

app = FastAPI()
producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

@app.on_event("startup")
async def startup_event():
    # Inicia o produtor Kafka
    await producer.start()
    print(f"Produtor Kafka iniciado. Servidores: {KAFKA_BOOTSTRAP_SERVERS}")

@app.on_event("shutdown")
async def shutdown_event():
    # Fecha o produtor Kafka
    await producer.stop()
    print("Produtor Kafka encerrado.")

@app.post("/enviar")
async def enviar_mensagem(mensagem: Mensagem):
    """
    Endpoint REST que recebe um JSON e envia a mensagem para o Kafka.
    """
    try:
        # Serializa a mensagem Pydantic para JSON (bytes)
        mensagem_json = mensagem.model_dump_json().encode('utf-8')
        
        # Envia a mensagem para o tópico
        await producer.send_and_wait(KAFKA_TOPIC, mensagem_json)
        
        print(f"Mensagem enviada para o tópico '{KAFKA_TOPIC}': {mensagem_json.decode()}")
        
        return {"status": "Mensagem enviada com sucesso!", "dados": mensagem}
    except Exception as e:
        print(f"Erro ao enviar mensagem para o Kafka: {e}")
        return {"status": "Erro ao enviar mensagem", "erro": str(e)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)