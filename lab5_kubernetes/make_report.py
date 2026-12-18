"""Build the lab report from checked logs and actual screen captures."""
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Image, Table, TableStyle, KeepTogether

ROOT = Path(__file__).resolve().parent
RESULT = json.loads((ROOT / "results/verification.json").read_text(encoding="utf-8"))
LOGS = ROOT / "logs"
assert "OOMKilled" in (LOGS / "oom.txt").read_text(encoding="utf-8")
assert "Preempted" in (LOGS / "scheduling.txt").read_text(encoding="utf-8")
assert "exceeded quota" in (LOGS / "quota.txt").read_text(encoding="utf-8")
assert RESULT["identical_parts"] == 8

pdfmetrics.registerFont(TTFont("Arial", "C:/Windows/Fonts/arial.ttf"))
pdfmetrics.registerFont(TTFont("ArialBold", "C:/Windows/Fonts/arialbd.ttf"))
styles = getSampleStyleSheet()
styles.add(ParagraphStyle(name="TitleRU", fontName="ArialBold", fontSize=17, leading=21, spaceAfter=12, alignment=TA_CENTER))
styles.add(ParagraphStyle(name="H1RU", fontName="ArialBold", fontSize=12, leading=15, spaceBefore=13, spaceAfter=7, keepWithNext=True))
styles.add(ParagraphStyle(name="BodyRU", fontName="Arial", fontSize=9.3, leading=13, spaceAfter=7))
styles.add(ParagraphStyle(name="SmallRU", fontName="Arial", fontSize=8, leading=10.5, spaceAfter=5))
styles.add(ParagraphStyle(name="CaptionRU", fontName="Arial", fontSize=8, leading=10, alignment=TA_CENTER, spaceAfter=10))

story = []
def p(text, style="BodyRU"):
    story.append(Paragraph(escape(text), styles[style]))
def h(text):
    p(text, "H1RU")
def shot(name, caption):
    path = ROOT / "screenshots" / name
    assert path.exists(), path
    im = Image(str(path))
    im.drawWidth = 170*mm
    im.drawHeight = im.imageHeight * im.drawWidth / im.imageWidth
    story.append(KeepTogether([im, Paragraph(escape(caption), styles["CaptionRU"])]))
def table(rows, widths=None):
    data = [[Paragraph(escape(str(x)), styles["SmallRU"]) for x in row] for row in rows]
    t = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT")
    t.setStyle(TableStyle([
        ("BACKGROUND", (0,0), (-1,0), colors.HexColor("#e8eef5")),
        ("GRID", (0,0), (-1,-1), .3, colors.HexColor("#bac5d0")),
        ("VALIGN", (0,0), (-1,-1), "TOP"),
        ("LEFTPADDING", (0,0), (-1,-1), 5), ("RIGHTPADDING", (0,0), (-1,-1), 5),
        ("TOPPADDING", (0,0), (-1,-1), 4), ("BOTTOMPADDING", (0,0), (-1,-1), 4),
    ]))
    story.append(t)
    story.append(Spacer(1, 5*mm))

p("Домашняя работа 5. Управление ресурсами Kubernetes и сравнение с YARN и Mesos", "TitleRU")
p("Чунихина Валерия, группа J3310.", "SmallRU")
p("https://github.com/programmerochka/MapReduce/tree/master/lab5_kubernetes", "SmallRU")
h("Цель и исходные данные")
p("В локальном кластере kind с Kubernetes 1.37.0 запущен код подсчёта пар навыков из ДЗ 3. Сегмент включает вакансии программистов и разработчиков 1С. Источник имеет 229 388 строк и размер 847 619 384 байта. Файл перенесён в RustFS внутри кластера, в бакет dataset. Размер блока 64 МиБ, всего 13 задач Map и 8 задач Reduce. Правила фильтрации, нормализации навыков и расчёта медианы взяты без изменений из jobs/mapper.py и jobs/reducer_stats.py.")
h("Кластер, образ и хранилище")
p("Образ vacancies-lab5:latest собран из Dockerfile. В отдельном пространстве имён работают Service rustfs и PersistentVolumeClaim объёмом 3 ГиБ. Map и Reduce обращались к s3://dataset/it_vacancies_2024.csv через внутренний адрес http://rustfs:9000. Доступ передан через Kubernetes Secret, значения ключей в репозиторий не включены.")
shot("00-cluster.jpg", "Рисунок 1. Кластер и завершённые параллельные задания")
shot("06-storage.jpg", "Рисунок 2. RustFS, Service и постоянный том внутри Kubernetes")
h("Заявки и пределы памяти")
p("Для основной серии mapper запросил 256 МиБ и имел предел 1536 МиБ. Максимальный измеренный пик cgroup среди 13 контейнеров составил 251 588 608 байт, около 240 МиБ. Контрольная задача с пределом 64 МиБ завершилась состоянием OOMKilled и кодом 137. После измерения выбран предел 384 МиБ, около 1,6 измеренного пика. Повторный запуск mapper успешно завершился с пиком 251 367 424 байта. Пик относится к cgroup контейнера и не равен сумме памяти всех задач.")
shot("01-oom.jpg", "Рисунок 3. OOMKilled при пределе 64 МиБ")
shot("02-tuned.jpg", "Рисунок 4. Успешный запуск при пределе 384 МиБ")
h("Планирование, приоритеты и квота")
p("Узел объявил 20 CPU. Задача низкого приоритета зарезервировала 16 CPU, после чего запрос другой задачи на 5 CPU остался в Pending с событием Insufficient cpu. Задача высокого приоритета с запросом 5 CPU привела к событию Preempted для первой задачи. После освобождения ресурсов запустились и высокоприоритетная задача, и ожидавшая задача. Это показывает разницу между заявкой ресурса и фактической загрузкой процессора.")
shot("03-scheduling.jpg", "Рисунок 5. Ожидание CPU и вытеснение по приоритету")
p("В отдельном пространстве имён квота requests.cpu равна 1 CPU. Job с запросом 1500m был создан, но контроллер не смог создать Pod: событие FailedCreate содержит exceeded quota. Квота действует на суммарные заявки пространства имён, а не на фактическую загрузку узла.")
shot("04-quota.jpg", "Рисунок 6. Отказ создания Pod из за превышения ResourceQuota")
h("Сверка с ДЗ 3")
p("Все 8 файлов part были скачаны из RustFS и побайтно сопоставлены с результатом ДЗ 3 и его SHA256. Совпали все 30 224 пары, частоты и медианы. Сумма вхождений вакансий равна 231 925, вхождений с зарплатой 143 228, сумма медиан 82 114 972 рубля. Ниже десять наиболее частых пар.")
rows = [["Пара навыков", "Вакансий", "Медиана net, руб."]]
for row in RESULT["top_10"]:
    rows.append([row["pair"], row["vacancies"], row["median_net"]])
table(rows, [110*mm, 27*mm, 33*mm])
shot("05-results.jpg", "Рисунок 7. Проверка полного совпадения и начало топа пар")
h("Сопоставление Kubernetes, YARN и Mesos")
p("В YARN ResourceManager распределяет ресурсы между приложениями, NodeManager управляет контейнерами на узлах, а ApplicationMaster конкретного приложения запрашивает контейнеры и следит за задачами. В данной работе близкими по роли компонентами Kubernetes являются планировщик, kubelet и контроллер Job. Прямого аналога ApplicationMaster как обязательного процесса внутри каждого Job нет: управление заданиями обеспечивают контроллеры Kubernetes.")
p("В Mesos мастер предлагает фреймворкам ресурсы через resource offers, а собственный планировщик фреймворка решает, какие предложения принять и какие задачи запустить. Kubernetes принимает Pod с заявкой ресурсов и планировщик выбирает узел. Mesos делит решение о размещении между распределителем ресурсов и фреймворком, поэтому соответствие не является буквальным.")
p("Ограничение памяти Kubernetes остановило контейнер с OOMKilled; заявка CPU привела к ожиданию; PriorityClass вызвал вытеснение; ResourceQuota запретила создание Pod сверх лимита пространства имён. Аналогичные задачи управления ресурсами у YARN решаются через контейнеры и политику очередей, у Mesos через предложения ресурсов и ограничения ролей. В опытах запускались только Kubernetes и RustFS; выводы о YARN и Mesos основаны на их документации, а не на измерениях этих систем.")
table([
    ["Вопрос", "Kubernetes", "YARN", "Mesos"],
    ["Кто выделяет ресурс", "Планировщик размещает Pod на узле", "ResourceManager выделяет контейнеры", "Мастер предлагает ресурс фреймворку"],
    ["Кто выбирает задачи", "Контроллер Job создаёт Pod", "ApplicationMaster управляет задачами приложения", "Планировщик фреймворка принимает предложение"],
    ["Единица запуска", "Pod с одним или несколькими контейнерами", "Контейнер YARN", "Задача фреймворка в executor"],
    ["Изоляция нагрузки", "Заявки и пределы Pod, квота пространства имён", "Очереди и ресурсы контейнеров", "Роли, квоты и доли ресурсов"],
], [32*mm, 48*mm, 45*mm, 45*mm])
p("В этой работе Kubernetes выполнил расчёт без изменения алгоритма ДЗ 3 и дал наблюдаемые механизмы управления ресурсами. Совпадение всех файлов результата подтверждает, что размещение программы в контейнерах не изменило вычисление пар навыков.")
def footer(canvas, doc):
    canvas.setFont("Arial", 8)
    canvas.drawRightString(195*mm, 12*mm, str(doc.page))

doc = SimpleDocTemplate(str(ROOT / "REPORT.pdf"), pagesize=A4,
                        leftMargin=20*mm, rightMargin=20*mm,
                        topMargin=17*mm, bottomMargin=18*mm)
doc.build(story, onFirstPage=footer, onLaterPages=footer)
print(ROOT / "REPORT.pdf")
