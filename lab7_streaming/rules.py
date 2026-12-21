"""Детерминированный классификатор. Задержка выполняется в сервисе."""
import html
import re

MODEL = 'regex-1c-v1'
grades = [
    ('lead', r'\b(?:team\s*lead|lead|тим\s*лид|руководител\w*|лидер\w*\s+команд\w*)\b'),
    ('senior', r'\b(?:senior|sr|сеньор\w*|синьор\w*|ведущ\w*|старш\w*)\b'),
    ('middle', r'\b(?:middle|mid|мидл\w*|миддл\w*|средн\w+\s+уровн\w*)\b'),
    ('junior', r'\b(?:junior|jr|джун\w*|стажер\w*|младш\w*|начинающ\w*)\b')]


def clean(s):
    return ' '.join(re.sub('<[^>]*>', ' ', html.unescape(s)).lower().replace('ё','е').split())


def classify(row):
    title, body = clean(row['name']), clean(row['description'])
    grade = next((label for text in (title, body) for label,pat in grades
                  if re.search(pat,text)), 'unknown')
    text = title+' '+body
    text = re.sub(r'\b(?:не\s+удален\w*|без\s+удален\w*|удален\w*\s+не\s+(?:предусмотрен\w*|рассматрива\w*))', '', text)
    remote = re.search(r'\b(?:удален(?:но|ная|ный|ке|ку|ка|ном|ную|ного|нoм|ным)|дистанционн\w*|remote|из дома)\b',text)
    office = re.search(r'\b(?:(?:в|из)\s+(?:наш\w+\s+)?офис\w*|офисный формат|офисная работа)\b',text)
    hybrid = re.search(r'\b(?:гибрид\w*|hybrid|смешанн\w+\s+(?:график|формат))\b',text)
    if hybrid or (remote and office and re.search(r'частично|дн\w*\s+в\s+офис|совмещ\w*',text)):
        form = 'гибрид'
    elif remote:
        form = 'удалённо'
    elif office:
        form = 'офис'
    else:
        form = 'не указано'
    return grade, form
