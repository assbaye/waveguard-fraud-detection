# producer.py — Simulateur de transactions Mobile Money WaveGuard
# Enrichi : bursts frauduleux, is_flagged, partitionnement explicite

from confluent_kafka import Producer
from faker import Faker
import json, time, random, uuid
from datetime import datetime, timezone

fake = Faker('fr_FR')

BROKER = 'localhost:9092'
TOPIC = 'transactions'

# Liste de comptes (50 comptes normaux)
ACCOUNTS = [f'SN_{i:04d}' for i in range(1, 51)]

# Comptes suspects — déclenchent des bursts frauduleux
FRAUD_ACCOUNTS = ['SN_0042', 'SN_0007', 'SN_0013']

conf = {'bootstrap.servers': BROKER}
producer = Producer(conf)


def delivery_report(err, msg):
    if err:
        print(f'[ERREUR] Livraison échouée : {err}')
    else:
        print(
            f'[OK] sender={msg.key().decode()} | '
            f'Topic={msg.topic()} | '
            f'Partition={msg.partition()} | '
            f'Offset={msg.offset()}'
        )


def generate_transaction(sender_id=None, fraud=False):
    """
    Génère une transaction Mobile Money.
    - Si fraud=True : montant élevé (800k–2M FCFA) et is_flagged=True
    - Si fraud=False : montant normal (500–150k FCFA) et is_flagged=False
    - sender_id peut être forcé (pour les bursts)
    """
    if sender_id is None:
        sender_id = random.choice(FRAUD_ACCOUNTS if fraud else ACCOUNTS)

    amount = (
        random.randint(800_000, 2_000_000) if fraud
        else random.randint(500, 150_000)
    )

    return {
        'transaction_id': str(uuid.uuid4()),
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'sender_id': sender_id,
        'receiver_id': random.choice(ACCOUNTS),
        'amount_fcfa': amount,
        'transaction_type': random.choice(['P2P', 'PAIEMENT_MARCHAND', 'RETRAIT']),
        'location': random.choice(['Dakar', 'Thiès', 'Saint-Louis', 'Ziguinchor', 'Kaolack']),
        'is_flagged': fraud,  # Vérité terrain pour valider la détection
    }


def send_transaction(tx):
    """
    Envoie une transaction vers Kafka.
    La clé = sender_id garantit que toutes les transactions
    d'un même compte vont dans la même partition (partitionnement explicite).
    """
    producer.produce(
        TOPIC,
        key=tx['sender_id'].encode('utf-8'),  # Partitionnement par compte
        value=json.dumps(tx).encode('utf-8'),
        callback=delivery_report
    )
    producer.poll(0)


def send_fraud_burst(sender_id):
    """
    Simule une attaque par vélocité :
    8 transactions en rafale espacées de 50ms depuis le même compte.
    Cela déclenche la Règle 1 (> 5 tx en 5 minutes).
    """
    print(f'\n[BURST] Attaque vélocité détectée depuis {sender_id} — envoi de 8 tx en rafale')
    for i in range(8):
        tx = generate_transaction(sender_id=sender_id, fraud=True)
        send_transaction(tx)
        time.sleep(0.05)  # 50ms entre chaque transaction
    print(f'[BURST] Burst terminé pour {sender_id}\n')


# Lancement du Producer 
print('=' * 55)
print('   WaveGuard Producer démarré — Ctrl+C pour arrêter')
print('=' * 55)

try:
    burst_counter = 0  # Compteur pour déclencher les bursts périodiquement

    while True:
        burst_counter += 1

        # Toutes les 30 transactions : déclencher un burst frauduleux
        # depuis un compte aléatoire parmi FRAUD_ACCOUNTS
        if burst_counter % 30 == 0:
            fraud_sender = random.choice(FRAUD_ACCOUNTS)
            send_fraud_burst(fraud_sender)

        # Transaction normale avec 10% de chance d'être suspecte
        is_fraud = random.random() < 0.10
        tx = generate_transaction(fraud=is_fraud)
        send_transaction(tx)

        # Rythme normal : 5 à 20 transactions par seconde
        time.sleep(random.uniform(0.05, 0.3))

except KeyboardInterrupt:
    print('\nArrêt du producer...')
    producer.flush()
    print('Toutes les transactions ont été envoyées. Au revoir !')
