# Публичный API реестра лицензий АСЛН

Документ фиксирует то, что проверено на живом сервере 2026-11-27. Он нужен, чтобы
при изменениях на стороне Роснедр было понятно, что именно сломалось.

## Источник данных

| Что | Значение |
| --- | --- |
| Дашборд | `https://bi.rfgf.ru/viewer/public?dashboardGuid=80c8b717806e4546a6c5414d04751efc` |
| Endpoint | `POST https://bi.rfgf.ru/corelogic/api/query` |
| Авторизация | заголовок `authorization: Bearer NoAuth` (публичный доступ) |
| Клиент | `curl_cffi` с профилем браузера (`impersonate = "chrome"`): TLS/HTTP2-отпечаток Chrome |
| Формат | JSON, `content-type: application/json` |
| Размер ответа | 24 824 строки: ≈6,5 МБ с базовыми колонками, ≈97 МБ с дополнительными, 2–10 с |

Данные отдаёт OLAP-движок Visiology. Запрос — это описание «сырой» таблицы:
набор колонок-атрибутов, серверные фильтры и параметры постраничной выдачи.

## Схема из двух запросов

Так же работал прежний `Parser/client/reestr.py`:

1. запрос с `limit = 1` → из `result.recordCount` узнаём общее число строк;
2. запрос с `limit = recordCount` → забираем все строки за один раз.

`recordCount` **всегда глобальный**: он не зависит от `limit`/`offset` и равен числу
строк, подходящих под фильтр. `offset` сервер молча ограничивает допустимым
диапазоном. Второй запрос дешевле делать целиком: страницы по 10 тыс. строк
заметно медленнее.

## Обязательные элементы payload

```jsonc
{
  "QueryType": "GetRawOlapData+Query",
  "RawOlapSettings": {
    "databaseId": "Main",
    "measureGroup": {
      "columns": [ /* ... */ ],
      "filters": [ /* ... */ ],
      "times": [],
      "id": "R_asln_count_VO_VIS_LC_CAT"
    },
    "lazyLoadOptions": {
      "columnSorts": [{ "columnindex": 7, "order": 0 }],
      "offset": 0,
      "limit": 1000
    }
  },
  "CalculationQueries": [],
  "AdditionalLogs": { "widgetGuid": "...", "dashboardGuid": "...", "sheetGuid": "..." },
  "WidgetGuid": "e804987bdc12451ba45d23f3edd8808c"
}
```

Проверенные ограничения сервера:

* **`guid` и `kind` у каждой колонки обязательны.** Если убрать `guid`/`kind`/`type`
  из `measureGroup.columns`, сервер отвечает `HTTP 500`.
* **`lazyLoadOptions` обязателен.** Без него — `HTTP 500` с телом
  `{"errorMessage": "Value cannot be null. (Parameter 'lazyLoadOptions')"}`.
* **`limit >= 1`.** При `limit = 0` приходит `HTTP 200` и `hasError: true`.
* Неизвестный `attributeId` в фильтре → `HTTP 200` + `hasError: true`
  с текстом про ненайденное измерение.
* Порядок колонок в `result.data.cols` совпадает с порядком в запросе.

## Формат ответа

```jsonc
{
  "hasError": false,
  "result": {
    "recordCount": 24824,
    "data": {
      "cols": [["Дата регистрации лицензии"], ["Уровень полномочий"], /* ... */],
      "values": [["2012-03-23", /* ... */], ["Территориальный орган Роснедр", /* ... */]]
    }
  }
}
```

`values` — колонко-ориентированный массив: `values[i]` содержит значения i-й колонки.
Все значения — строки либо `null`; даты приходят в формате `YYYY-MM-DD`.
Поэтому `geolfond.api.parse_table()` проверяет, что число колонок и массивов
совпадает и что все колонки одинаковой длины.

## Фильтры

Фильтры передаются списком групп, внутри группы элементы складываются по «И»:

```jsonc
"filters": [[
  { "selectedFilterValues": ["Действует", "Просрочена"],
    "attributeId": "lc_time_status",
    "dimensionOrDimensionRoleId": { "type": "DimensionIdDto", "kind": "DimensionIdDto",
                                    "value": "Litsenziya_ASLN_s_ID" },
    "useExcluding": false }
]]
```

| Атрибут | Поле `Filters` | Значения (2026-11-27) |
| --- | --- | --- |
| `terr_authority` | `authority_level` | `Территориальный орган Роснедр` (22 035), `Роснедра` (2 789) |
| `lc_time_status` | `status` | `Действует` (24 822), `Просрочена` (2) |
| `lic_lc_cat_type_abr` | `registry_section` | `ТПИ` (12 215), `ПВ` (7 984), `УВС` (4 203), `Прочие` (422) |
| `lic_lc_cat_type_abr_Podgrupp` | `mineral_group` | 9 значений, см. `KNOWN_VALUES` в `query.py` |
| `Tip_reestra` | `registry_type` | `УВС`, `ТПИ`, `ПТВ`, `МинПВ`, `БД`, `ЛГ`, `ТЭ`, `ПромПВ` |

Важно: **фильтры реально режут выборку**. Без `filters` (пустой список) сервер
отдаёт 288 151 строку вместо 24 824. Поэтому `Filters()` по умолчанию повторяет
фильтры дашборда: 4 уровня полномочий (фактически встречаются 2) и 2 статуса.

В полной выборке уровни полномочий такие: `Орган власти субъекта РФ` — 148 918,
`Территориальный орган Роснедр` — 127 854, `Роснедра` — 11 379; статусы:
`Аннулирована` — 190 148, `Действует` — 97 996, `Просрочена` — 7. Значений
`Территориальный` и `Федеральный` из фильтра дашборда в данных нет — поэтому
дашборд не показывает лицензии региональных органов власти.

Проверочные числа: `УВС` — 4 203, `Tip_reestra = УВС` — 4 204,
`УВС + Действует + Роснедра` — 1 533.

## Колонки и итоговая схема

| `attributeId` | Заголовок в `cols` | Поле DataFrame | Примечание |
| --- | --- | --- | --- |
| `date_reg_start` | Дата регистрации лицензии | `reg_date` | `YYYY-MM-DD` → datetime |
| `terr_authority` | Уровень полномочий | `authority_level` | |
| `lc_number_full` | Лицензия | `license_number` | уникальна (24 824 / 24 824) |
| `lic_link` | Ссылка в АСЛН | `asln_link` | содержит `id_lc`, иногда `code_lc_cat_type` |
| `lc_time_status` | Статус лицензии | `status` | |
| `lic_lc_cat_type_abr` | Разделы реестра лицензий | `registry_section` | |
| `lic_lc_cat_type_abr_Podgrupp` | Подгруппа полезных ископаемых | `mineral_group` | |
| `Tip_reestra` | Тип реестра | `registry_type` | |

Производные поля:

* `year`, `month` — из `reg_date` (`month` — строка `YYYY-MM`);
* `asln_id` — параметр `id_lc` из ссылки АСЛН (присутствует во всех строках);
* `cat_type_code` — параметр `code_lc_cat_type` из ссылки, **может отсутствовать**
  (850 строк из 24 824), поэтому колонка nullable;
* `vid_rabot`, `vid_rabot_name` — код вида работ из последней буквы номера
  лицензии (`П` — геологическое изучение, `Р` — совмещённое пользование, `Э` —
  разведка и добыча, `Д` — другие виды работ; сюда же попадают незнакомые буквы)
  и его расшифровка. В API таких колонок нет, они считаются на клиенте.

В новой выгрузке **нет** владельца, ИНН, координат и предыдущих/следующих лицензий,
поэтому прежние поля `owner`, `INN`, `N`, `E`, `rad_N`, `rad_E`, `prev_lic`,
`forw_lic`, `Last`, `matrix` не формируются.

## Дополнительные колонки карточки лицензии

При `extended=True` (`--columns extended`, по умолчанию) к базовым добавляются
18 атрибутов того же измерения `Litsenziya_ASLN_s_ID` — это те же сведения, что
на сайте rosnedra.gov.ru. Имена полей взяты из словаря `cols.py` прежнего
проекта, кроме `status`: оно занято статусом лицензии, поэтому «Статус участка
недр» называется `area_status`. Дубли (`num`, `date`, `type`, `link_alsn`)
не запрашиваются — их уже отдают `license_number`, `reg_date`, `mineral_group`
и `asln_link`.

| `attributeId` | Заголовок в `cols` | Поле DataFrame | `cols.py` |
| --- | --- | --- | --- |
| `pi` | ПИ | `mineral_type` | — (детальнее, чем `type`) |
| `region_name_sf` | Субъект РФ | `state` | `state` |
| `Naimenovanie_uchastka_nedr_predo` | Наименование участка недр… | `name` | `name` |
| `lic_company_name_inn` | Пользователь недр, ИНН и ОГРН | `owner_full` | `owner_full` |
| `koord` | Координаты | `coords` | `coords` |
| `Svedeniya_o_pereoformlenii_litse` | Сведения о переоформлении лицензии… | `forw_full` | `forw_full` |
| `PrevLicenzList_Links` | Предыдущие лицензии АСЛН | `prew_full` | `prew_full` |
| `Rekviziti_dokumenta_na_osnovanii` | Реквизиты документа, на основании которого выдана лицензия… | `doc_details` | `doc_details` |
| `lic_department` | Уполномоченный орган власти | `agency` | `agency` |
| `area_nedr_category` | Категория участка недр | `area_status` | `status` |
| `lic_purpose` | Целевое назначение работ | `purpose` | `purpose` |
| `Nalichie_polnogo_elektronnogo_ob` | Наличие полного электронного образа | `image` | `image` |
| `rcart_link` | Ссылка на карточку лицензии | `link` | `link` |
| `Svedeniya_o_vnesenii_izmenenii_i` | Сведения о внесении изменений и дополнений… | `changes` | `changes` |
| `Rekviziti_prikaza_o_prekrascheni` | Сведения о прекращении, приостановлении и ограничении… | `ordered` | `ordered` |
| `annul_date` | Дата аннулирования лицензии | `date_stop` | `date_stop` |
| `date_reg_end` | Дата окончания действия лицензии | `date_end` | `date_end` |
| `Srok_i_usloviya_priostanovleniya` | Срок и условия приостановления… | `stop_end_conditions` | `stop_end_conditions` |

Заполненность на выгрузке 2026-11-27 (24 824 строки, фильтры дашборда):

| Поле | Пустых | Почему |
| --- | --- | --- |
| `mineral_type` | 426 | у части лицензий не указан вид ПИ |
| `coords` | 133 | нет координат в АСЛН |
| `forw_full` | 24 824 | у действующих лицензий переоформления ещё нет |
| `prew_full` | 17 147 | первая лицензия в цепочке |
| `changes` | 11 425 | изменения не вносились |
| `ordered`, `stop_end_conditions` | 24 625 | действующие лицензии не прекращены |
| `date_stop` | 24 824 | аннулированных лицензий в выборке нет |

Остальные поля заполнены у всех строк. `guid` новых колонок сервер не проверяет —
в `query.py` он вычислен как md5 от `attributeId`. Настоящие guid-ы этих колонок
получить неоткуда: они лежат в дашборде карточки лицензии
(`dashboardGuid=424bcc30…`), а он требует авторизации и анонимно отвечает
`hasError`.

Excel обрезает значения длиннее 32 767 символов (такие встречаются в `coords`);
`save.py` делает это явно и пишет предупреждение в лог. В CSV и JSON значения
сохраняются полностью.

## Постраничная выдача

Сортировка задаётся `columnSorts[0].columnindex`. Индекс 7 (`Tip_reestra`)
неуникален, поэтому при постраничном чтении строки «съезжают» и страницы
перекрываются. Для устойчивой пагинации сортировать нужно по уникальной колонке —
`columnindex = 2` (`Лицензия`). Так работает `geolfond history`
(`AslnClient.iter_pages`): запрос с `limit=1` узнаёт `recordCount`, затем
страницы по 25 000 строк с возрастающим `offset`.

Проверено на полной выборке 288 151 строки (2026-11-27): 12 страниц, 0 перекрытий,
0 пропусков. `geolfond download` пагинацию не использует — он делает два запроса
и проверяет, что `len(rows) == recordCount`.

Номер лицензии в группе мер не уникален: 1 562 номера встречаются дважды
(1 565 лишних строк) — это разные записи реестра, например `АРХ00153ТЭ` есть и в
`БД` от 05.04.1995 (`id_lc=163466`), и в `ТПИ` от 15.07.2008 (`id_lc=425038`).
Поэтому при сборке истории строки не схлопываются, а связи строятся по номеру
лицензии.

## Кеш сырых страниц

Ответы API можно сохранять на диск (`geolfond.cache.RawCache`) — каталог на
запрос, файл на страницу:

```
data/cache/asln-all-extended-1f3a2b4c5d/manifest.json
data/cache/asln-all-extended-1f3a2b4c5d/page_000000000.json.gz
```

* ключ каталога — хеш запроса: фильтры, набор колонок (`basic`/`extended`),
  колонка сортировки и размер страницы; смена любого из них даёт новый набор;
* страница — `cols`/`values`/`recordCount` ровно как в ответе сервера, сжатые
  gzip; имя файла — `offset`, поэтому прерванная выгрузка продолжается с первой
  недостающей страницы;
* `manifest.json` хранит описание запроса, `recordCount` последнего запуска и
  список страниц с числом строк и временем скачивания; файл пишется атомарно
  (временный файл + `os.replace`), а битые страницы и манифест игнорируются и
  скачиваются заново;
* страница берётся из кеша, только если число строк в ней совпадает с ожидаемым:
  после обновления данных на сервере меняется `recordCount`, и страницы
  перекачиваются.

`geolfond history --offline` собирает книгу только из кеша и завершается
понятной ошибкой, если какой-то страницы не хватает; `--refresh` игнорирует
готовые страницы, `--no-cache` отключает кеш совсем.

## Структура дашборда и guid-ы

`geolfond guids` делает тот же запрос, что и сам дашборд при открытии:

```jsonc
{ "QueryType": "GetDashboardAggregateRoot+Query", "DashboardGuid": "80c8b717806e4546a6c5414d04751efc" }
```

В ответе `result`:

| Поле | Что внутри |
| --- | --- |
| `guid`, `name`, `lastModified` | сам дашборд |
| `sheets[].guid`, `sheets[].name` | листы; у АСЛН один лист `7226d892…` |
| `sheets[].widgets[].guid`, `.type` | виджеты: `DataGrid`, `Filter`, `PieChart`, `TextWidget` |
| `sheets[].widgets[].dataSettings.rawOlapSettings.measureGroup` | `id` группы мер, `columns`, `filters` |
| `…measureGroup.columns[]` | `attributeId`, `guid`, `dimensionId.value` — ровно то, что идёт в payload |

Виджет выгрузки — `DataGrid e804987b…` с группой мер `R_asln_count_VO_VIS_LC_CAT`:
его колонки и есть `COLUMNS` из `query.py`, guid-ы совпадают один в один. Остальные
виджеты (фильтры, диаграммы, тексты) колонок выгрузки не содержат.

Команда печатает листы, виджеты и колонки, сохраняет сырой JSON
(`data/asln_dashboard.json`) и сверяет guid-ы с `query.py`; с флагом `--check`
возвращает код 1 при расхождении. Список дашбордов анонимно недоступен:
`GetDashboardList+Query` отдаёт пустой `treeItems`, поэтому `dashboardGuid`
по-прежнему берётся из ссылки на дашборд.

## Как обновить описание запроса

### Справочник атрибутов и структура БД

Список всех измерений и атрибутов отдаёт тот же endpoint:

```jsonc
{ "QueryType": "GetOlapStructure+Query", "DatabaseId": "Main" }
```

В ответе `result.measureGroups` (393 группы), `result.dimensions` (523 измерения)
и у каждого измерения `attributes: [{ id, name, type }]`. У `Litsenziya_ASLN_s_ID`
327 атрибутов — нужный `attributeId` ищется по `name` (именно так найдены поля
карточки лицензии).

Полное описание дашборда (все виджеты, их колонки, фильтры и `guid`):

```jsonc
{ "QueryType": "GetDashboardAggregateRoot+Query", "DashboardGuid": "80c8b717806e4546a6c5414d04751efc" }
```

Проверка одного атрибута — payload с одной колонкой и `limit = 1`. Неизвестный
`attributeId` даёт `hasError` с текстом `Attribute "..." not found in dimension`,
атрибут из чужой таблицы — `Table "..." not found`.

### Порядок действий

1. `uv run geolfond guids --check --no-save` — покажет, изменились ли лист, виджет
   и guid-ы колонок (живой запрос структуры дашборда).
2. Если поменялся сам дашборд — открыть его, в DevTools → Network найти запрос
   `query` и сохранить тело в `tests/data/payload_reference.json`.
3. Обновить `COLUMNS`/`EXTENDED_COLUMNS` (attributeId/guid/заголовки) в
   `src/geolfond/query.py` и пример ответа `tests/data/response_page.json`.
4. `uv run pytest` — тест `test_default_payload_matches_dashboard_request`
   и `test_structure.py` покажут расхождения.
5. `uv run geolfond guids --check` — убедиться, что живой дашборд совпадает
   с `query.py`.

