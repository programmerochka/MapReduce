import unittest
from rules import classify


class RulesTest(unittest.TestCase):
    def test_examples(self):
        for name, description, expected in [
            ('Стажёр 1С', 'Работа в офисе', ('junior','офис')),
            ('Разработчик 1С', 'Гибридный график', ('unknown','гибрид')),
            ('Ведущий разработчик', 'Из дома', ('senior','удалённо')),
            ('Тимлид', 'Удалёнка не предусмотрена', ('lead','не указано')),
            ('Middle', 'В команде есть senior. Работа удалённо', ('middle','удалённо')),
            ('Junior', 'Удалённо или гибрид', ('junior','гибрид')),
            ('Программист', 'Сопровождение 1С', ('unknown','не указано')),
        ]:
            with self.subTest(name=name):
                self.assertEqual(classify(dict(name=name,description=description)),expected)


if __name__ == '__main__':
    unittest.main()
