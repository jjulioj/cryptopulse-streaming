import json
import os
import websocket
from azure.eventhub import EventHubProducerClient, EventData
from dotenv import load_dotenv
from azure.eventhub import TransportType

# Carrega as variáveis ocultas do seu arquivo .env
load_dotenv()

CONNECTION_STR = os.getenv("EVENT_HUBS_CONNECTION_STRING")
EVENT_HUB_NAME = "binance-trades" # Confirme se foi esse nome que você deu ao tópico na Azure

# Inicializa o "Caminhão de Entrega" (Producer)
producer = EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION_STR,
    eventhub_name=EVENT_HUB_NAME,
    transport_type=TransportType.AmqpOverWebsocket # <--- A CHAVE DO SUCESSO
)

def on_message(ws, message):
    try:
        # A Azure prefere receber "lotes" (batches) de eventos por questão de performance
        event_data_batch = producer.create_batch()
        event_data_batch.add(EventData(message))
        
        # Dispara o lote para a nuvem
        producer.send_batch(event_data_batch)
        
        # Vamos imprimir no console só para termos o prazer visual de ver funcionando
        data = json.loads(message)
        print(f"[ENVIADO] Preço BTC: {data.get('p')} | Quantidade: {data.get('q')}")
    except Exception as e:
        print(f"Erro ao enviar para o Event Hubs: {e}")

def on_error(ws, error):
    print(f"Erro no WebSocket: {error}")

def on_close(ws, close_status_code, close_msg):
    print("--- Conexão com a Binance Encerrada ---")

def on_open(ws):
    print("--- Conectado à Binance ---")
    print("Iniciando streaming de trades de BTC/USDT na velocidade da luz...")

if __name__ == "__main__":
    # Endpoint oficial e gratuito da Binance para streaming em tempo real
    BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    
    ws = websocket.WebSocketApp(
        BINANCE_WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    
    # Trava o script num loop infinito escutando a corretora
    ws.run_forever()