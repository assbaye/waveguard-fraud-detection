# metrics_exporter.py — Export des métriques WaveGuard pour Grafana
# À lancer en parallèle du producer et du detector
# Actualise un fichier JSON toutes les 15 secondes

import time
import json
import os
from pyspark.sql import SparkSession

#  Configuration Spark 
spark = SparkSession.builder \
    .appName('WaveGuard_MetricsExporter') \
    .getOrCreate()

spark.sparkContext.setLogLevel('WARN')

# Chemin du fichier de métriques lu par Grafana
METRICS_FILE = '/tmp/shared_metrics/waveguard_metrics.json'

# Chemins des données Parquet générées par le détecteur
PATH_VELOCITY = '/tmp/waveguard_lake/velocity'
PATH_VOLUME   = '/tmp/waveguard_lake/volume'

print('=' * 55)
print('   WaveGuard Metrics Exporter démarré')
print(f'   Fichier de métriques : {METRICS_FILE}')
print('   Actualisation toutes les 15 secondes')
print('=' * 55)

while True:
    try:
        metrics = {
            'timestamp': time.time(),
            'velocity_alerts': 0,
            'volume_alerts': 0,
            'top_fraudster_velocity': 'N/A',
            'top_fraudster_volume': 'N/A',
            'total_alerts': 0,
        }

        #  Métriques vélocité 
        if os.path.exists(PATH_VELOCITY):
            try:
                df_velocity = spark.read.parquet(PATH_VELOCITY)
                count_v = df_velocity.count()
                metrics['velocity_alerts'] = count_v
                if count_v > 0:
                    top_v = (
                        df_velocity
                        .groupBy('sender_id')
                        .count()
                        .orderBy('count', ascending=False)
                        .first()
                    )
                    metrics['top_fraudster_velocity'] = top_v['sender_id']
            except Exception:
                print('[INFO] Données vélocité en cours d\'écriture — en attente...')
        else:
            print('[INFO] Pas encore de données vélocité — en attente...')

        # Métriques volume 
        if os.path.exists(PATH_VOLUME):
            try:
                df_volume = spark.read.parquet(PATH_VOLUME)
                count_vol = df_volume.count()
                metrics['volume_alerts'] = count_vol
                if count_vol > 0:
                    top_vol = (
                        df_volume
                        .groupBy('sender_id')
                        .count()
                        .orderBy('count', ascending=False)
                        .first()
                    )
                    metrics['top_fraudster_volume'] = top_vol['sender_id']
            except Exception:
                print('[INFO] Données volume en cours d\'écriture — en attente...')
        else:
            print('[INFO] Pas encore de données volume — en attente...')
        # Total alertes 
        metrics['total_alerts'] = (
            metrics['velocity_alerts'] + metrics['volume_alerts']
        )

        # Écriture du fichier JSON
        with open(METRICS_FILE, 'w') as f:
            json.dump(metrics, f, indent=2)

        print(
            f"[{time.strftime('%H:%M:%S')}] "
            f"Vélocité={metrics['velocity_alerts']} alertes | "
            f"Volume={metrics['volume_alerts']} alertes | "
            f"Total={metrics['total_alerts']} | "
            f"Top fraudeur={metrics['top_fraudster_velocity']}"
        )

    except Exception as e:
        print(f'[ERREUR] {e}')

    # Pause 15 secondes avant la prochaine actualisation
    time.sleep(15)
