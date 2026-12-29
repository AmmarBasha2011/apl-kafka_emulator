Last updated: 2026-12-08

# مكتبة kafka_emulator للغة APL

مكتبة kafka_emulator للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `kafka_emulator`.

## التثبيت

```
عمار مكتبة تحميل kafka_emulator
```

أو من داخل مشروعك:

```apl
استورد kafka_emulator
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `kafka_emulator`، فلازم تكون متسطبة:

```
pip install kafka_emulator
```

## الكلمات اللي بتضيفها

**36 عنصراً عربياً** (الدوال: 31، الثوابت: 5).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_ب_64_ديكود` | `kafka_emulator.template_helpers.b64decode` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_ب_64_ينكود` | `kafka_emulator.template_helpers.b64encode` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_تاريخ_أضف` | `kafka_emulator.template_helpers.date_add` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_تسلسل` | `kafka_emulator.template_helpers.seq` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_تودي` | `kafka_emulator.template_helpers.today` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_جلب_تيمبلات_هيلبيرس` | `kafka_emulator.template_helpers.get_template_helpers` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_جينيرات_ويد` | `kafka_emulator.template_helpers.generate_uuid` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_دت_فورمات` | `kafka_emulator.template_helpers.dt_format` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_شا_256` | `kafka_emulator.template_helpers.sha256` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_عشوائي_نص` | `kafka_emulator.template_helpers.random_string` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_مد_5` | `kafka_emulator.template_helpers.md5` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_نو` | `kafka_emulator.template_helpers.now` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_ورلديكود` | `kafka_emulator.template_helpers.urldecode` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_ورلينكود` | `kafka_emulator.template_helpers.urlencode` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_يبوتش` | `kafka_emulator.template_helpers.epoch` | دالة |
| `كافكا_يمولاتور_تيمبلات_هيلبيرس_يبوتش_مس` | `kafka_emulator.template_helpers.epoch_ms` | دالة |
| `كافكا_يمولاتور_دوراتيون_بارس_دوراتيون` | `kafka_emulator.duration.parse_duration` | دالة |
| `كافكا_يمولاتور_كلي_انتظار_فور_كيبريس` | `kafka_emulator.cli.wait_for_keypress` | دالة |
| `كافكا_يمولاتور_كلي_برينت_إلى_ستدير_اند_يكسيت` | `kafka_emulator.cli.print_to_stderr_and_exit` | دالة |
| `كافكا_يمولاتور_كلي_ريندير_تيمبلات` | `kafka_emulator.cli.render_template` | دالة |
| `كافكا_يمولاتور_كلي_شغّل` | `kafka_emulator.cli.run` | دالة |
| `كافكا_يمولاتور_كلي_شغّل_سيناريو` | `kafka_emulator.cli.run_scenario` | دالة |
| `كافكا_يمولاتور_موديلس_باوس_ستيب` | `kafka_emulator.models.PauseStep` | دالة |
| `كافكا_يمولاتور_موديلس_ديفاولتس` | `kafka_emulator.models.Defaults` | دالة |
| `كافكا_يمولاتور_موديلس_ستيب` | `kafka_emulator.models.Step` | دالة |
| `كافكا_يمولاتور_موديلس_ستيب_بالضبط_واحد_ستيب` | `kafka_emulator.models.Step.exactly_one_step` | دالة |
| `كافكا_يمولاتور_موديلس_سيناريو` | `kafka_emulator.models.Scenario` | دالة |
| `كافكا_يمولاتور_موديلس_سيند_ستيب` | `kafka_emulator.models.SendStep` | دالة |
| `كافكا_يمولاتور_موديلس_كافكا_إعداد` | `kafka_emulator.models.KafkaConfig` | دالة |
| `كافكا_يمولاتور_موديلس_كافكا_افتراضي` | `kafka_emulator.models.KafkaDefault` | دالة |
| `كافكا_يمولاتور_موديلس_نوم_ستيب` | `kafka_emulator.models.SleepStep` | دالة |
| `كافكا_يمولاتور_كلي_COLOR_CYAN` | `kafka_emulator.cli.COLOR_CYAN` | ثابت |
| `كافكا_يمولاتور_كلي_COLOR_GREEN` | `kafka_emulator.cli.COLOR_GREEN` | ثابت |
| `كافكا_يمولاتور_كلي_COLOR_RESET` | `kafka_emulator.cli.COLOR_RESET` | ثابت |
| `كافكا_يمولاتور_كلي_COLOR_ماجينتا` | `kafka_emulator.cli.COLOR_MAGENTA` | ثابت |
| `كافكا_يمولاتور_كلي_COLOR_يلو` | `kafka_emulator.cli.COLOR_YELLOW` | ثابت |
