# Testar a validacao de topicos e filtros (common/topics.py).
# Correr na raiz do projeto: python3 -m unittest discover -s tests -v

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from common.topics import valid_filter, valid_topic  # noqa: E402


class TopicTests(unittest.TestCase):

    def test_valid_topics(self):
        for topic in ("north/station7/temperature", "south/s1/humidity", "a/b/c"):
            with self.subTest(topic=topic):
                self.assertTrue(valid_topic(topic))

    def test_invalid_topics(self):
        invalid = (
            "",                                    # vazio
            "north",                               # 1 nivel
            "north/station7",                      # 2 niveis
            "north/station7/temperature/extra",    # 4 niveis
            "north//temperature",                  # nivel vazio
            "/station7/temperature",               # comeca por /
            "north/station7/",                     # acaba em /
            "north/*/temperature",                 # * num topico
            "north/station7/*",                    # um filtro nao e um topico
            "north/station 7/temperature",         # espaco
        )
        for topic in invalid:
            with self.subTest(topic=topic):
                self.assertFalse(valid_topic(topic))


class FilterTests(unittest.TestCase):

    def test_valid_filters(self):
        for topic_filter in ("north/station7/temperature", "north/station7/*", "north/*"):
            with self.subTest(topic_filter=topic_filter):
                self.assertTrue(valid_filter(topic_filter))

    def test_invalid_filters(self):
        invalid = (
            "",                                    # vazio
            "*",                                   # so o asterisco
            "/*",                                  # prefixo vazio
            "north*",                              # * sem /
            "north/sta*",                          # * a meio de um nivel
            "north/*/temperature",                 # * no meio
            "north/station7/temperature/*",        # prefixo de 3 niveis: nada corresponde
            "north//*",                            # nivel vazio
            "north/station7",                      # 2 niveis sem /*
            "north/station7/temperature/x",        # 4 niveis
        )
        for topic_filter in invalid:
            with self.subTest(topic_filter=topic_filter):
                self.assertFalse(valid_filter(topic_filter))


if __name__ == "__main__":
    unittest.main()
