"""مولّد تلقائياً — مكتبة kafka_emulator لـ APL.

مكتبة kafka_emulator للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية kafka_emulator، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

KAFKA_EMULATOR_FUNCS = {
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_ب_64_ديكود": "kafka_emulator.template_helpers.b64decode",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_ب_64_ينكود": "kafka_emulator.template_helpers.b64encode",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_تاريخ_أضف": "kafka_emulator.template_helpers.date_add",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_تسلسل": "kafka_emulator.template_helpers.seq",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_تودي": "kafka_emulator.template_helpers.today",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_جلب_تيمبلات_هيلبيرس": "kafka_emulator.template_helpers.get_template_helpers",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_جينيرات_ويد": "kafka_emulator.template_helpers.generate_uuid",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_دت_فورمات": "kafka_emulator.template_helpers.dt_format",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_شا_256": "kafka_emulator.template_helpers.sha256",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_عشوائي_نص": "kafka_emulator.template_helpers.random_string",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_مد_5": "kafka_emulator.template_helpers.md5",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_نو": "kafka_emulator.template_helpers.now",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_ورلديكود": "kafka_emulator.template_helpers.urldecode",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_ورلينكود": "kafka_emulator.template_helpers.urlencode",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_يبوتش": "kafka_emulator.template_helpers.epoch",
    "كافكا_يمولاتور_تيمبلات_هيلبيرس_يبوتش_مس": "kafka_emulator.template_helpers.epoch_ms",
    "كافكا_يمولاتور_دوراتيون_بارس_دوراتيون": "kafka_emulator.duration.parse_duration",
    "كافكا_يمولاتور_كلي_انتظار_فور_كيبريس": "kafka_emulator.cli.wait_for_keypress",
    "كافكا_يمولاتور_كلي_برينت_إلى_ستدير_اند_يكسيت": "kafka_emulator.cli.print_to_stderr_and_exit",
    "كافكا_يمولاتور_كلي_ريندير_تيمبلات": "kafka_emulator.cli.render_template",
    "كافكا_يمولاتور_كلي_شغّل": "kafka_emulator.cli.run",
    "كافكا_يمولاتور_كلي_شغّل_سيناريو": "kafka_emulator.cli.run_scenario",
    "كافكا_يمولاتور_موديلس_باوس_ستيب": "kafka_emulator.models.PauseStep",
    "كافكا_يمولاتور_موديلس_ديفاولتس": "kafka_emulator.models.Defaults",
    "كافكا_يمولاتور_موديلس_ستيب": "kafka_emulator.models.Step",
    "كافكا_يمولاتور_موديلس_ستيب_بالضبط_واحد_ستيب": "kafka_emulator.models.Step.exactly_one_step",
    "كافكا_يمولاتور_موديلس_سيناريو": "kafka_emulator.models.Scenario",
    "كافكا_يمولاتور_موديلس_سيند_ستيب": "kafka_emulator.models.SendStep",
    "كافكا_يمولاتور_موديلس_كافكا_إعداد": "kafka_emulator.models.KafkaConfig",
    "كافكا_يمولاتور_موديلس_كافكا_افتراضي": "kafka_emulator.models.KafkaDefault",
    "كافكا_يمولاتور_موديلس_نوم_ستيب": "kafka_emulator.models.SleepStep",
}

KAFKA_EMULATOR_CONSTS = {
    "كافكا_يمولاتور_كلي_COLOR_CYAN": "kafka_emulator.cli.COLOR_CYAN",
    "كافكا_يمولاتور_كلي_COLOR_GREEN": "kafka_emulator.cli.COLOR_GREEN",
    "كافكا_يمولاتور_كلي_COLOR_RESET": "kafka_emulator.cli.COLOR_RESET",
    "كافكا_يمولاتور_كلي_COLOR_ماجينتا": "kafka_emulator.cli.COLOR_MAGENTA",
    "كافكا_يمولاتور_كلي_COLOR_يلو": "kafka_emulator.cli.COLOR_YELLOW",
}

IMPORT_MODULES = ['kafka_emulator', 'kafka_emulator.cli', 'kafka_emulator.duration', 'kafka_emulator.models', 'kafka_emulator.template_helpers']
IMPORT_CHECK = r"(?<![\w.])(?:kafka_emulator)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

KAFKA_EMULATOR_HELP = [
    "# kafka_emulator - مكتبة kafka_emulator للغة APL",
]

_KAFKA_EMULATOR_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _kafka_emulator_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in KAFKA_EMULATOR_CONSTS:
        return KAFKA_EMULATOR_CONSTS[word]
    if word in KAFKA_EMULATOR_FUNCS:
        return KAFKA_EMULATOR_FUNCS[word] + (open_paren or "")
    return match.group(0)


def KAFKA_EMULATOR_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _KAFKA_EMULATOR_TOKEN.sub(_kafka_emulator_replace, text)
