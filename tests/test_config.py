# Testar a leitura da configuracao: formato, conversoes, listas ordenadas e erros por papel.
# Correr na raiz do projeto: python3 -m unittest discover -s tests -v

import sys
import tempfile
import unittest
from pathlib import Path


# faz com que src seja importavel mesmo quando o teste e corrido na raiz do projeto
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from common.config import load_config  

# Exemplos da figura 4 do enunciado
BROKER = """
# broker1
bind         = 10.0.3.20
control_port = 7310
data_port    = 7311
duration     = 60
evict_after  = 5
"""

PUBLISHER = """
broker_control = 10.0.3.20:7310
log            = /tmp/tp2/pub1.log
start_after    = 2
drain          = 10
publish        = north/station7/temperature qos=1 count=200 rate=10
publish        = north/station7/humidity qos=2 count=100 rate=5
"""

SUBSCRIBER = """
broker_control = 10.0.3.20:7310
log            = /tmp/tp2/sub1.log
duration       = 45
subscribe      = north/station7/humidity qos=2                  # no arranque
at             = 20 unsubscribe=north/station7/humidity         # aos 20 s, cancela
at             = 25 subscribe=north/station7/temperature qos=1 # aos 25 s, subscreve
"""


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def load(self, text, role):
        """Escreve o texto num ficheiro temporario e le o com load_config."""
        path = Path(self.tmp.name) / "test.conf"
        path.write_text(text, encoding="utf-8")
        return load_config(str(path), role)

    def assertConfigError(self, text, role, fragment=""):
        """Confirma que o ficheiro da erro e que a mensagem contem o fragmento."""
        with self.assertRaises(ValueError) as caught:
            self.load(text, role)
        self.assertIn(fragment, str(caught.exception))

    # --- Ficheiros corretos ---

    def test_broker(self):
        self.assertEqual(
            self.load(BROKER, "broker"),
            {
                "bind": "10.0.3.20",
                "control_port": 7310,
                "data_port": 7311,
                "duration": 60.0,
                "evict_after": 5.0,
                "peer": [],
            },
        )

    def test_publisher_keeps_order(self):
        config = self.load(PUBLISHER, "publisher")
        self.assertEqual(config["broker_control"], ("10.0.3.20", 7310))
        self.assertEqual(config["log"], "/tmp/tp2/pub1.log")
        self.assertEqual(config["start_after"], 2.0)
        self.assertEqual(config["drain"], 10.0)
        self.assertEqual(
            config["publish"],
            [
                {"topic": "north/station7/temperature", "qos": 1, "count": 200, "rate": 10.0},
                {"topic": "north/station7/humidity", "qos": 2, "count": 100, "rate": 5.0},
            ],
        )

    def test_subscriber_with_comments_and_at(self):
        config = self.load(SUBSCRIBER, "subscriber")
        self.assertEqual(config["duration"], 45.0)
        self.assertEqual(config["subscribe"], [{"filter": "north/station7/humidity", "qos": 2}])
        self.assertEqual(
            config["at"],
            [
                {"time": 20.0, "action": "unsubscribe", "filter": "north/station7/humidity"},
                {"time": 25.0, "action": "subscribe", "filter": "north/station7/temperature", "qos": 1},
            ],
        )

    def test_peers_keep_order(self):
        config = self.load(BROKER + "peer = 10.0.4.20:7310\npeer = 10.0.5.20:7320\n", "broker")
        self.assertEqual(config["peer"], [("10.0.4.20", 7310), ("10.0.5.20", 7320)])

    def test_absent_lists_are_empty(self):
        text = PUBLISHER.replace("publish ", "#publish ")
        self.assertEqual(self.load(text, "publisher")["publish"], [])
        text = SUBSCRIBER.replace("subscribe ", "#subscribe ").replace("at ", "#at ")
        config = self.load(text, "subscriber")
        self.assertEqual((config["subscribe"], config["at"]), ([], []))

    def test_windows_line_endings(self):
        self.assertEqual(self.load(BROKER.replace("\n", "\r\n"), "broker")["data_port"], 7311)

    def test_project_phase1_files(self):
        folder = ROOT / "configs" / "fase1"
        for name, role in (("broker1", "broker"), ("pub1", "publisher"), ("sub1", "subscriber")):
            with self.subTest(name):
                load_config(str(folder / f"{name}.conf"), role)

    # --- Erros nas chaves ---

    def test_key_errors(self):
        cases = [
            ("falta", BROKER.replace("evict_after  = 5", ""), "broker", "evict_after"),
            ("repetida", BROKER + "duration = 30\n", "broker", "duration"),
            ("outro papel", BROKER + "log = /tmp/x.log\n", "broker", "nao pertence ao papel broker"),
            ("erro de escrita", BROKER.replace("control_port", "contol_port"), "broker", "contol_port"),
            ("sem igual", BROKER + "isto nao tem igual\n", "broker", "isto nao tem igual"),
            ("valor vazio", BROKER + "drain =\n", "broker", "drain"),
        ]
        for name, text, role, fragment in cases:
            with self.subTest(name):
                self.assertConfigError(text, role, fragment)

    # --- Erros nos valores ---

    def test_value_errors(self):
        cases = [
            ("porta grande", BROKER.replace("7310", "70000"), "broker", "65535"),
            ("porta zero", BROKER.replace("7311", "0"), "broker", "65535"),
            ("porta texto", BROKER.replace("7310", "abc"), "broker", ""),
            ("log relativo", PUBLISHER.replace("/tmp/tp2/pub1.log", "pub1.log"), "publisher", "absoluto"),
            ("qos 3", PUBLISHER.replace("qos=1", "qos=3"), "publisher", "qos"),
            ("rate 0", PUBLISHER.replace("rate=10", "rate=0"), "publisher", "rate"),
            ("count negativo", PUBLISHER.replace("count=200", "count=-5"), "publisher", "count"),
            ("sem count", PUBLISHER.replace(" count=200", ""), "publisher", "count"),
            ("sem qos", PUBLISHER.replace(" qos=1", ""), "publisher", "qos"),
            ("subscribe sem qos", SUBSCRIBER.replace("humidity qos=2", "humidity"), "subscriber", "qos"),
            ("subscribe qos 0", SUBSCRIBER.replace("humidity qos=2", "humidity qos=0"), "subscriber", "qos"),
            ("at sem qos", SUBSCRIBER.replace("temperature qos=1", "temperature"), "subscriber", "qos"),
            ("at invalido", SUBSCRIBER.replace("20 unsubscribe=", "20 cancel="), "subscriber", ""),
        ]
        for name, text, role, fragment in cases:
            with self.subTest(name):
                self.assertConfigError(text, role, fragment)


if __name__ == "__main__":
    unittest.main()
