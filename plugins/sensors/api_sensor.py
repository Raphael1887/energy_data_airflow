from __future__ import annotations
 
import logging
 
from airflow.providers.http.sensors.http import HttpSensor
from airflow.exceptions import AirflowException
 
log = logging.getLogger(__name__)
 
class APIAvailabilitySensor(HttpSensor):
    """
    Capteur custom pour l'API data.gouv.fr, avec des valeurs par défaut spécifiques.
   
    Vérifie l'accessibilité de l'API en recherchant un statut HTTP 200.
    """
 
    def __init__(
        self,
        *,
        http_conn_id: str = "http_data_gouv_api", # ID de connexion Airflow à définir
        endpoint: str = "api/1/datasets/r/ab58f6c8-2f11-4e20-946a-4c6251546935",
        # Définition des critères requis:
        poke_interval: float = 30.0,        # 30 secondes
        timeout: float = 60.0 * 5,          # 5 minutes
        mode: str = "reschedule",           # Mode reschedule pour économiser les workers
        **kwargs,
    ):
        # Fonction de vérification: s'assurer que la réponse est 200 (par défaut pour HttpSensor, mais explicité ici)
        def response_check(response):
            if response.status_code == 200:
                log.info(f"API disponible. Statut: {response.status_code}")
                return True
            log.warning(f"API indisponible. Statut: {response.status_code}")
            return False
 
        super().__init__(
            http_conn_id=http_conn_id,
            endpoint=endpoint,
            response_check=response_check,
            poke_interval=poke_interval,
            timeout=timeout,
            mode=mode,
            **kwargs,
        )
 
# Assurez-vous d'utiliser cet import dans votre DAG
APISensor = APIAvailabilitySensor