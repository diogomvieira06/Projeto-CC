# Testar o formato dos registos: <timestamp_ms> <id> <topico> <message_id>, uma linha por publicacao.
# Correr na raiz do projeto: python3 -m unittest discover -s tests -v

# formato da linha, relogio em milisegundos, ordem das linhas e o flush

import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from common.delivery_log import write_log  # noqa: E402


class DeliveryLogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "sub1.log"

    def test_line_format(self):
        before = int(time.time() * 1000)
        with open(self.path, "w", encoding="utf-8") as file:
            write_log(file, "sub1", "north/station7/temperature", "1000")
        after = int(time.time() * 1000)

        fields = self.path.read_text(encoding="utf-8").split(" ")
        self.assertEqual(len(fields), 4)
        timestamp, process_id, topic, message_id = fields
        self.assertEqual(process_id, "sub1")
        self.assertEqual(topic, "north/station7/temperature")
        self.assertEqual(message_id, "1000\n")

        # Tempo Unix em milissegundos, do relogio do sistema
        self.assertTrue(timestamp.isdigit())
        self.assertLessEqual(before, int(timestamp))
        self.assertLessEqual(int(timestamp), after + 1)

    def test_one_line_per_call_in_order(self):
        with open(self.path, "w", encoding="utf-8") as file:
            for message_id in ("1", "2", "3"):
                write_log(file, "pub1", "north/station7/humidity", message_id)

        lines = self.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual([line.split()[3] for line in lines], ["1", "2", "3"])

    def test_line_is_on_disk_before_file_is_closed(self):
        # O flush garante que a linha nao se perde se o processo for terminado (SIGKILL)
        with open(self.path, "w", encoding="utf-8") as file:
            write_log(file, "sub1", "north/station7/temperature", "7")
            on_disk = self.path.read_text(encoding="utf-8")
        self.assertTrue(on_disk.endswith(" sub1 north/station7/temperature 7\n"))


if __name__ == "__main__":
    unittest.main()
