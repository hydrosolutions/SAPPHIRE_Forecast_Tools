# Передача системы KGHM — чек-лист для ИТ

**Ситуация:** система уже больше года работает в продуктивном режиме на сервере KGHM.
Синоптики обучены и пользуются ею ежедневно.

Эта передача переводит **администрирование системы** от Поставщика к ИТ-службе KGHM. Это не
развёртывание и не обучение пользователей.

---

## Сначала задайте эти значения

От развёртывания к развёртыванию меняется только одно значение — имя каталога данных. Всё
остальное выводится из него. Эти переменные действуют только в текущем сеансе терминала —
после повторного подключения выполните этот блок снова.

```bash
read -rp "Data directory name (e.g. kyg_data_forecast_tools): " DD
export DATA_DIR="/data/$DD"
export ENV_FILE="$DATA_DIR/config/.env_develop_kghm"
export REPO=/data/SAPPHIRE_Forecast_Tools
ls -l "$ENV_FILE" && echo "OK"
```

---

## Глава 1 — Работает ли система прямо сейчас?

### 1.1 Запустите проверку состояния

Одна команда. Она ничего не меняет, определяет реальную конфигурацию, а не предполагает
задокументированную, и сообщает, что не так.

```bash
cd "$REPO"
bash bin/handover_healthcheck.sh
```

Она проверяет: структуру развёртывания, контейнеры, все конечные точки сервисов, актуальность
данных, недавние сбои конвейера, cron, мониторинг, резервные копии, подключение к iEasyHydro,
диск, а также то, правильно ли скрипты-обёртки сообщают о сбоях.

Как читать результат:

| Результат | Значение |
|---|---|
| `[ OK ]` | Ничего делать не нужно |
| `[WARN]` | Работает, но требует решения — исправьте или письменно зафиксируйте, почему это допустимо |
| `[FAIL]` | **Блокирует подписание.** Устраните или официально примите в письменном виде |

Код завершения — `0`, если сбоев нет, иначе `1`, — поэтому позже проверку можно запускать из
cron.

Сохраните первый запуск как эталон «до»:

```bash
bash bin/handover_healthcheck.sh > ~/handover_healthcheck_$(date +%F).txt 2>&1
```

Если env-файл не определяется автоматически, передайте его явно:
`--env-file "$ENV_FILE"`

### 1.2 Зафиксируйте текущую рабочую конфигурацию

```bash
{
  echo "=== $(date '+%F %H:%M') on $(hostname), user $(whoami) ==="
  docker ps --filter name=sapphire- --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
  echo "--- cron (may belong to another account) ---"; crontab -l 2>/dev/null
  echo "--- systemd ---"; systemctl list-unit-files | grep -iE "docker-monitor|log.watcher|ieh|tunnel|sapphire"
  echo "--- images ---"; docker images 'mabesa/sapphire-*' --format '{{.Repository}}:{{.Tag}} {{.CreatedSince}}'
  echo "--- repo ---";  git -C "$REPO" log -1 --oneline
  echo "--- disk ---";  df -h / /var/lib/docker
} > ~/handover_snapshot.txt
cat ~/handover_snapshot.txt
```

---

## Глава 2 — Новые учётные записи и смена секретов

> Переподключались после **«Сначала задайте эти значения»**? Выполните тот блок снова, прежде
> чем продолжать.

Сначала сделайте резервную копию. `-r 0` сохраняет все дампы — `-r 30` из плановой задачи
удалит всё старше 30 дней, причём очистка выполняется даже тогда, когда само резервное
копирование не удалось:

```bash
cd "$REPO"
bash bin/backup_sapphire_db.sh -d /var/backups/sapphire -r 0 -e "$ENV_FILE"
echo "Exit: $?"     # должно быть 0, прежде чем продолжать
```

### 2.1 Создайте ИТ-службе KGHM собственную учётную запись

> **Ничего не разворачивается заново.** Новая учётная запись Linux — это просто вход в систему,
> она не владеет программным обеспечением. Контейнеры Docker, `/data` и сервисы systemd —
> общесистемные, поэтому новая учётная запись сразу после входа видит ту же работающую систему.
> Никакой установки, копирования или простоя. Привязаны к учётной записи только cron и
> переменные оболочки.

```bash
read -rp "New account username: " ACCT
sudo adduser "$ACCT"
sudo usermod -aG sudo,docker "$ACCT"
sudo mkdir -p /home/"$ACCT"/.ssh && sudo chmod 700 /home/"$ACCT"/.ssh
sudo tee /home/"$ACCT"/.ssh/authorized_keys > /dev/null    # вставьте их открытый ключ, затем Enter, затем Ctrl-D
sudo chmod 600 /home/"$ACCT"/.ssh/authorized_keys
sudo chown -R "$ACCT": /home/"$ACCT"/.ssh
```

KGHM проверяет самостоятельно, со своего компьютера:

```bash
read -rp "Account username: " ACCT; read -rp "Server address: " SERVER
ssh "$ACCT@$SERVER" 'groups && docker ps && curl -sf http://localhost:8000/health/ready'
```

В выводе `groups` должна быть **`docker`** — без неё `docker ps` завершится ошибкой доступа.

Две вещи привязаны к учётной записи, и их нужно перенести:

- **Переменные оболочки** — скопируйте блок `export` из `~/.bashrc` пользователя `sapphire`
- **Cron** — оставьте у `sapphire`; просмотреть можно командой `sudo crontab -u sapphire -l`

### 2.2 Смените простые секреты

```bash
E="$ENV_FILE"
cp "$E" "$E.pre-handover"
sed -i "s|^JWT_SECRET_KEY=.*|JWT_SECRET_KEY=$(openssl rand -hex 32)|" "$E"
sed -i "s|^API_KEY=.*|API_KEY=$(openssl rand -hex 32)|"               "$E"
chmod 600 "$E"
```

Смена `JWT_SECRET_KEY` **разлогинивает всех синоптиков**. Они входят снова с тем же паролем —
но предупредите их заранее, иначе ИТ получит звонки в поддержку.

### 2.3 Смените пароль базы данных — здесь есть ловушка

Изменение `POSTGRES_PASSWORD` в `.env` **само по себе ничего не делает**. Эта переменная
читается только при первом создании тома Postgres, поэтому спустя год работающие базы данных
по-прежнему хранят старый пароль. Смените его *внутри* каждой базы, затем обновите файл:

```bash
read -rsp "Current POSTGRES_PASSWORD: " CUR_PW; echo
NEW_PW=$(openssl rand -base64 24)
for c in preprocessing postprocessing user auth; do
  docker exec -e PGPASSWORD="$CUR_PW" sapphire-$c-db \
    psql -U postgres -c "ALTER USER postgres WITH PASSWORD '${NEW_PW}';"
done
sed -i "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=${NEW_PW}|" "$E"
unset NEW_PW CUR_PW
```

### 2.4 Перезапустите и проверьте

```bash
cd "$REPO"
source bin/utils/common_functions.sh
read_configuration "$E"
docker compose -f sapphire/docker-compose.yml up -d --force-recreate
sleep 30
bash bin/handover_healthcheck.sh
```

Сравните с файлом «до» из 1.1 — **ничего не должно стать хуже**.

```bash
rm "$E.pre-handover"        # только когда проверка состояния чистая
```

Если что-то сломалось: `cp "$E.pre-handover" "$E"` и перезапуск. Именно для этого и сделана
копия.

### 2.5 Передайте остальные учётные записи

- [ ] **SMTP** — оповещения отправляются с почтового ящика KGHM получателям KGHM; отправьте тестовое
- [ ] **Внешнее хранилище резервных копий** — принадлежит KGHM, доступно на запись пользователю cron
- [ ] **Реестр образов** — `docker pull mabesa/sapphire-preprunoff:latest` выполняется успешно
- [ ] **GitHub** — доступ на чтение к репозиторию и трекеру задач (права на коммит не нужны)
- [ ] **Учётная запись администратора дашборда** для ИТ KGHM, затем деактивация учётных записей Поставщика (3.2)
- [ ] Всё перечисленное сохранено в менеджере секретов KGHM

---

## Глава 3 — Процедуры

> Переподключались после **«Сначала задайте эти значения»**? Выполните тот блок снова, прежде
> чем продолжать.

Две процедуры, и риск у них очень разный.

**Управление пользователями (3.2) — рутина**: создать учётную запись, сбросить пароль,
деактивировать ушедшего сотрудника. Делайте это когда нужно. Необратимо только *удаление*
учётной записи, и в 5.2 оно отнесено к действиям «сначала эскалируйте».

**Восстановление базы данных (3.1) — не рутина.** Оно удаляет рабочие данные, прежде чем вернуть
резервную копию, и 5.2 предписывает эскалировать, а не пытаться делать это в одиночку. Здесь
процедура расписана полностью, чтобы вы могли выполнять её *вместе* с Поставщиком на связи, а
ежеквартальную тренировку в конце 3.1 могли безопасно проводить самостоятельно.

### 3.1 Восстановление базы данных

> **Позвоните Поставщику до начала**, если только это не тренировка из конца этого раздела. Это
> единственная процедура в руководстве, которая уничтожает данные до их восстановления, и
> неверный дамп или пропущенный шаг изнутри процедуры уже не исправить. Поэтому 5.2 относит её к
> действиям «сначала эскалируйте».

Прочитайте весь раздел, прежде чем что-либо вводить. Восстановление **удаляет текущую базу
данных** перед загрузкой резервной копии.

> Каждая команда ниже — **одна строка**, даже если она получается длинной. Вставляйте по одной.
> Команды, разбитые на несколько строк, ломаются, если терминал добавляет отступы при вставке.

#### Когда это нужно

| Ситуация | Восстанавливать? |
|---|---|
| Данные выглядят неверно или были удалены по ошибке | Да |
| База данных не запускается или повреждена | Да |
| Обновление прошло неудачно | Сначала попробуйте откат обновления (`doc/prod/update_deployment_checklist.md` §5) |
| Прогнозы устарели | **Нет** — проверьте подключение к iEasyHydro |

#### Какая база данных?

Их четыре, и они независимы. Восстанавливайте только нужную.

| Если проблема с… | База данных | Переменная | Остановить сервис |
|---|---|---|---|
| Стоком, метео, снегом, гидрографами | `preprocessing_db` | `PREPROCESSING_DB` | `preprocessing-api` |
| Прогнозами, метриками качества, бюллетенями | `postprocessing_db` | `POSTPROCESSING_DB` | `postprocessing-api` |
| Учётными записями дашборда | `user_db` | `USER_DB` | `user-api` **и** `auth-api` |
| Входом в систему, токенами | `auth_db` | `AUTH_DB` | `auth-api` |

Пример ниже восстанавливает **preprocessing**. Для другой базы замените три значения на шаге 2
по таблице выше.

#### Перед началом

Убедитесь, что резервные копии вообще существуют:

```bash
ls -lth /var/backups/sapphire/*.dump | head -8
```

Все четыре базы пишут в один каталог, с именами вида `<database>_<date>_<time>.dump`. **Нужно
выбрать дамп, имя которого соответствует восстанавливаемой базе** — `pg_restore` не
предупредит, если дать ему чужой. Шаг 2 отфильтрует список за вас.

Всё, что оканчивается на `.FAILED`, непригодно.

Предупредите синоптиков, что инструмент будет недоступен несколько минут.

---

#### Шаг 1 — Сначала сделайте свежую резервную копию

Даже повреждённую базу стоит сохранить. Если восстановление пойдёт не так, это ваш путь назад.

```bash
cd "$REPO"
bash bin/backup_sapphire_db.sh -d /var/backups/sapphire -r 0 -e "$ENV_FILE"
echo "Exit: $?"
```

> `-r 0` означает **сохранять все дампы**. Не используйте здесь `-r 30` из плановой задачи: он
> удаляет дампы старше 30 дней и срабатывает даже при неудачном резервном копировании. Если вы
> восстанавливаетесь из старого дампа, именно этот файл и будет уничтожен.

**Если выведено `Exit: 0`,** переходите к шагу 2.

**Если ошибка из-за того, что контейнер базы данных не запущен,** — это именно тот случай, ради
которого существует процедура: для резервного копирования контейнер должен работать, а вы здесь
как раз потому, что он не работает. Не останавливайтесь и не пропускайте защиту:

```bash
docker ps -a --filter name=sapphire- --format "{{.Names}}\t{{.Status}}"
```

- **Остальные базы работают** — их дампы созданы; отсутствует только дамп сломанной. Это
  ожидаемо. Продолжайте и полагайтесь на копию, сделанную на шаге 2.
- **Не работает ничего** — резервную копию не делайте и полностью полагайтесь на копию с шага 2.
  Сообщите Поставщику, прежде чем продолжать: восстановление без страховочной копии — шаг в
  одну сторону.

#### Шаг 2 — Задайте четыре значения, которые будут использоваться дальше

```bash
set -a; source "$ENV_FILE"; set +a

CONTAINER=sapphire-preprocessing-db      # из таблицы выше
TARGET_DB="${PREPROCESSING_DB}"          # из таблицы выше
SERVICE=preprocessing-api                # из таблицы выше
```

Теперь выведите дампы только **этой** базы, чтобы нельзя было по ошибке выбрать чужой:

```bash
ls -lth /var/backups/sapphire/"${TARGET_DB}"_*.dump | head -8
```

```bash
read -rp "Dump filename, exactly as listed above (ends in .dump): " DUMPNAME
DUMP_FILE="/var/backups/sapphire/$DUMPNAME"
ls -l "$DUMP_FILE" && echo "Restoring $TARGET_DB from $DUMP_FILE"
```

Если `ls` не находит файл, исправьте имя сейчас — следующие шаги предполагают, что он существует.

**Скопируйте его туда, где ничего не чистится.** От этого файла зависит всё восстановление:

```bash
mkdir -p ~/restore_safe && cp "$DUMP_FILE" ~/restore_safe/ && ls -l ~/restore_safe/
```

#### Шаг 3 — Остановите только сервис, использующий эту базу

```bash
cd "$REPO"
source bin/utils/common_functions.sh
read_configuration "$ENV_FILE"
docker compose -f sapphire/docker-compose.yml stop "$SERVICE"
```

> `read_configuration` обязателен. Compose нужны значения, которые вычисляются из расположения
> env-файла, и без них он работает с неверными путями — без какого-либо сообщения об ошибке.

**Контейнер базы данных оставьте работающим.** Восстановление подключается к нему.

#### Шаг 4 — Очистите базу данных

```bash
docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d postgres -c "DROP DATABASE IF EXISTS \"${TARGET_DB}\";"

docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d postgres -c "CREATE DATABASE \"${TARGET_DB}\" OWNER \"${POSTGRES_USER}\";"
```

Ожидаемый вывод: `DROP DATABASE`, затем `CREATE DATABASE`.

**Если выводится «database is being accessed by other users»:** что-то всё ещё подключено.
Вернитесь к шагу 3 и убедитесь, что сервис действительно остановлен (`docker ps | grep "$SERVICE"`).

#### Шаг 5 — Загрузите резервную копию

```bash
docker exec -i -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" pg_restore -U "${POSTGRES_USER}" -d "${TARGET_DB}" --no-owner --no-privileges < "$DUMP_FILE"
echo "Exit: $?"
```

На большой базе это может занять несколько минут.

- Предупреждения про `plpgsql` или комментарии — **нормально, игнорируйте**
- `Exit: 0` — успех
- Что-либо другое — прочитайте ошибку и не продолжайте

#### Шаг 6 — Снова запустите всё

```bash
docker compose -f sapphire/docker-compose.yml up -d
sleep 30
curl -sf http://localhost:8000/health/ready && echo " READY"
```

#### Шаг 7 — Убедитесь, что данные действительно на месте

Посчитайте строки в восстановленной базе:

```bash
docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d "${TARGET_DB}" -tAc "SELECT count(*) FROM runoffs;"
```

Используйте таблицу, соответствующую восстановленной базе: `runoffs` (preprocessing),
`forecasts` (postprocessing), `users` (user), `refresh_tokens` (auth).

Разумное число означает, что данные вернулись. **Ноль означает, что восстановление не
сработало** — на этом не останавливайтесь.

Затем полная проверка и дашборд:

```bash
bash bin/handover_healthcheck.sh
```

Откройте дашборд и убедитесь, что для известного поста отображаются данные.

---

#### Если что-то пошло не так

**Сначала снова остановите сервис** — шаг 6 его перезапустил, а шаг 4 не может удалить базу, к
которой что-то подключено:

```bash
docker compose -f sapphire/docker-compose.yml stop "$SERVICE"
```

Затем повторите шаги 4 и 5 с дампом, сделанным на шаге 1, — это исходное состояние. Если шаг 1
не удалось выполнить из-за остановленного контейнера, используйте копию с шага 2 в
`~/restore_safe/` — для этого вы её и сделали.

Если и это не помогло, остановитесь и эскалируйте. Сообщите: какая база, какой файл дампа,
точный текст ошибки и вывод `docker ps`.

---

#### Тренируйтесь заранее

Делать это впервые во время реального инцидента — верный путь к ошибкам. Раз в квартал
восстанавливайте во **временную** базу — ничего рабочего не затрагивается:

```bash
set -a; source "$ENV_FILE"; set +a
CONTAINER=sapphire-preprocessing-db
SCRATCH=restore_drill_$(date +%Y%m%d)
DUMP=$(ls -t /var/backups/sapphire/preprocessing*.dump | head -1)

docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d postgres -c "CREATE DATABASE ${SCRATCH};"
docker exec -i -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" pg_restore -U "${POSTGRES_USER}" -d "${SCRATCH}" --no-owner --no-privileges < "$DUMP"
echo "Exit: $?"
```

Сравните тренировочную копию с рабочей — числа должны быть близки:

```bash
for DB in "${SCRATCH}" "${PREPROCESSING_DB}"; do
  printf "%-28s " "$DB"
  docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d "$DB" -tAc "SELECT count(*) FROM runoffs;"
done
```

Затем удалите тренировочную копию:

```bash
docker exec -e PGPASSWORD="${POSTGRES_PASSWORD}" "$CONTAINER" psql -U "${POSTGRES_USER}" -d postgres -c "DROP DATABASE ${SCRATCH};"
```

Резервная копия, которую никто ни разу не восстанавливал, — не резервная копия.

### 3.2 Управление пользователями

Речь идёт о **входах в дашборд** — учётных записях, с которыми синоптики открывают инструмент.
Это не учётные записи Linux на сервере из главы 2.

**Экрана для этого нет.** Всё делается командами `curl` на сервере. Каждая команда ниже — одна
строка; вставляйте по одной.

---

#### Перед началом

Получите API-ключ один раз за сеанс. При вводе он не отображается:

```bash
read -rs -p "API key: " SAPPHIRE_API_KEY; echo
```

Значение — это `API_KEY` в файле настроек. Чтобы посмотреть его:

```bash
grep "^API_KEY=" "$ENV_FILE"
```

Две вещи, которые полезно знать до использования этих команд:

| | |
|---|---|
| **Создание** пользователя **не** требует API-ключа | `/api/auth/register` открыт |
| **Вход** использует форму, а не JSON | `--data-urlencode`, а не `-d '{...}'` |

На этом различии часто спотыкаются — вход через JSON возвращает непонятную ошибку «field
required», даже если имя пользователя и пароль верны.

---

#### Посмотреть, у кого есть учётная запись

```bash
curl -s http://localhost:8000/api/user/users/ -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool
```

Каждая запись показывает `id`, `username`, `email` и `is_active`. **Запомните `id`** — он нужен,
чтобы деактивировать или удалить пользователя.

Найти одного человека:

```bash
read -rp "Username: " U
curl -s "http://localhost:8000/api/user/users/by-username/$U" -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool
```

---

#### Добавить нового синоптика

**Шаг 1 — создайте учётную запись.** Значения запрашиваются по очереди; пароль не отображается:

```bash
read -r -p "Email: " EMAIL; read -r -p "Username: " USERNAME; read -r -p "Full name: " FULLNAME; read -rs -p "Password: " PW; echo
```

```bash
python3 -c 'import json,sys; print(json.dumps({"email":sys.argv[1],"username":sys.argv[2],"full_name":sys.argv[3],"password":sys.argv[4]}))' "$EMAIL" "$USERNAME" "$FULLNAME" "$PW" | curl -sS -X POST http://localhost:8000/api/auth/register -H "Content-Type: application/json" --data-binary @- | python3 -m json.tool
```

Правила, которые проверяет сервер — ошибка `422` означает, что одно из них нарушено:

- имя пользователя не короче **3** символов
- пароль не короче **8** символов
- email обязателен и не должен уже использоваться

**Шаг 2 — проверьте, что вход действительно работает.** Сделайте это до того, как сообщать, что
учётная запись готова:

```bash
curl -s -X POST http://localhost:8000/api/auth/login --data-urlencode "username=$USERNAME" --data-urlencode "password=$PW" | python3 -c "import sys,json; print('LOGIN OK' if 'access_token' in json.load(sys.stdin) else 'FAILED')"
```

**Шаг 3 — удалите пароль из памяти:**

```bash
unset PW
```

**Шаг 4 — сообщите человеку имя пользователя и пароль** по каналу, который не является историей
этого терминала. Попросите его сменить пароль самостоятельно (см. «Смена пароля» ниже).

---

#### Сотрудник ушёл — деактивируйте учётную запись

Предпочитайте деактивацию удалению. Она блокирует вход, но сохраняет запись о том, кто что делал.

**Шаг 1 — найдите его id:**

```bash
read -rp "Username: " U
curl -s "http://localhost:8000/api/user/users/by-username/$U" -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool
```

**Шаг 2 — деактивируйте:**

```bash
read -rp "User id: " ID
curl -s -X PUT "http://localhost:8000/api/user/users/$ID" -H "X-API-Key: $SAPPHIRE_API_KEY" -H "Content-Type: application/json" -d '{"is_active": false}' | python3 -m json.tool
```

В ответе должно быть `"is_active": false`.

**Шаг 3 — убедитесь, что вход действительно заблокирован:**

```bash
read -rsp "Their password: " THEIR_PW; echo
curl -s -X POST http://localhost:8000/api/auth/login --data-urlencode "username=$U" --data-urlencode "password=$THEIR_PW" | python3 -m json.tool
```

Ожидается ошибка, а не токен. Если вы не знаете его пароль, пропустите этот шаг и полагайтесь на
`is_active: false` из шага 2.

> **Эта проверка не доказывает, что доступ прекращён.** Она доказывает лишь, что нельзя начать
> *новый* сеанс. Тот, кто уже вошёл, продолжает работать: при обновлении и проверке токена не
> проверяется, активна ли ещё учётная запись, поэтому открытый дашборд работает до истечения
> срока токена. Если уход сотрудника важен — спор, вопрос безопасности — сообщите Поставщику и
> считайте учётную запись активной, пока он не подтвердит, что сеанс завершён.

Чтобы вернуть пользователя, повторите шаг 2 со значением `true`.

---

#### Удалить учётную запись навсегда

> **Сначала эскалируйте.** Это единственное необратимое действие в разделе, и 5.2 относит его к
> «остановитесь и позвоните». Деактивация (выше) блокирует вход и обратима — предпочитайте её,
> если Поставщик не согласовал необходимость удаления.

Это полностью удаляет запись.

```bash
read -rp "User id: " ID
curl -s -X DELETE "http://localhost:8000/api/user/users/$ID" -H "X-API-Key: $SAPPHIRE_API_KEY"
```

Убедитесь, что она удалена:

```bash
curl -s http://localhost:8000/api/user/users/ -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool | grep -c '"id"'
```

---

#### Смена пароля

**Пользователь меняет свой пароль сам** — ему нужно знать текущий. Он должен войти в систему,
поэтому используется его собственный токен доступа, а не API-ключ:

```bash
read -rp "Username: " U; read -rsp "Current password: " CUR_PW; echo
TOKEN=$(curl -s -X POST http://localhost:8000/api/auth/login --data-urlencode "username=$U" --data-urlencode "password=$CUR_PW" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
```

```bash
read -rsp "New password (8+ chars): " NEW_PW; echo
curl -s -X POST http://localhost:8000/api/auth/change-password -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d "{\"current_password\":\"$CUR_PW\",\"new_password\":\"$NEW_PW\"}"
```

```bash
unset TOKEN CUR_PW NEW_PW
```

**Пароль забыт — вы задаёте новый за пользователя.** Старый пароль не нужен, а id учётной записи
и роли сохраняются:

```bash
read -rp "User id: " ID; read -rsp "New password (8+ chars): " NEW_PW; echo
curl -s -X PUT "http://localhost:8000/api/user/users/$ID" -H "X-API-Key: $SAPPHIRE_API_KEY" -H "Content-Type: application/json" -d "{\"password\":\"$NEW_PW\"}" | python3 -m json.tool
```

Проверьте, что всё работает, прежде чем сообщать пользователю, затем удалите пароль из памяти:

```bash
read -rp "Username: " U
curl -s -X POST http://localhost:8000/api/auth/login --data-urlencode "username=$U" --data-urlencode "password=$NEW_PW" | python3 -c "import sys,json; print('LOGIN OK' if 'access_token' in json.load(sys.stdin) else 'FAILED')"
unset NEW_PW
```

> **Не** удаляйте и не создавайте учётную запись заново вместо этого — так теряются id и
> привязанные роли. И **не** редактируйте столбец `hashed_password` напрямую: его формат
> принадлежит сервису входа, и вписанное вручную значение молча не проходит аутентификацию —
> учётная запись выглядит нормально, но пользоваться ею нельзя.

---

#### Роли

Роли существуют, но большинство развёртываний их не использует — обычных учётных записей
достаточно. Сначала проверьте:

```bash
curl -s http://localhost:8000/api/user/roles/ -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool
```

Пустой список `[]` означает, что роли не используются. **Так и оставьте**, если они не нужны для
чего-то конкретного.

Если роль всё же нужна:

```bash
read -rp "Role name: " ROLE; read -rp "Role description: " ROLE_DESC
curl -s -X POST http://localhost:8000/api/user/roles/ -H "X-API-Key: $SAPPHIRE_API_KEY" -H "Content-Type: application/json" -d "{\"name\":\"$ROLE\",\"description\":\"$ROLE_DESC\"}" | python3 -m json.tool
```

```bash
read -rp "User id: " USERID; read -rp "Role id: " ROLEID
curl -s -X POST "http://localhost:8000/api/user/users/$USERID/roles/$ROLEID" -H "X-API-Key: $SAPPHIRE_API_KEY" | python3 -m json.tool
```

---

#### Если что-то не работает

| Сообщение | Причина |
|---|---|
| `HTTP 422` при создании | Имя пользователя короче 3 символов или пароль короче 8 |
| Ошибка дубликата при создании | Такой email или имя пользователя уже существует — проверьте через «Посмотреть, у кого есть учётная запись» |
| `field required` при входе | Отправлен JSON. Для входа нужен `--data-urlencode` |
| `401` при входе | Неверный пароль или учётная запись деактивирована |
| `403` или `401` на команде управления пользователями | Неверный или отсутствующий API-ключ — повторите «Перед началом» |
| Connection refused | Шлюз не работает — см. главу 4, «Конечные точки сервисов» |

---

#### Два правила безопасности

**Шлюз должен оставаться закрытым.** `/api/auth/register` не требует аутентификации, поэтому
любой, кто может достучаться до API, может создать себе учётную запись. Шлюз должен слушать
только localhost и никогда не публиковаться через публичный веб-прокси.

**API-ключ — это мастер-ключ.** Он позволяет просматривать, изменять и удалять любую учётную
запись. Храните его в файле настроек с правами `600`, никогда не пересылайте в чатах и общих
документах и никогда не вводите видимым аргументом команды — используйте приглашение `read -rs`
выше.

---

## Глава 4 — Что делать, если проверка состояния сообщает о проблеме

> Переподключались после **«Сначала задайте эти значения»**? Выполните тот блок снова, прежде
> чем продолжать.

По одному разделу на каждую проверку, в том порядке, в каком их выводит скрипт. Найдите своё
сообщение и выполните шаги. Каждая команда — одна строка; вставляйте по одной.

Сообщения проверки приводятся в оригинале на английском — именно так они выглядят в выводе.

Везде ниже `<data_dir>` — каталог данных развёртывания.

---

### Deployment layout (структура развёртывания)

**`[WARN] env permissions are 644 — should be 600`**

Файл настроек содержит пароль базы данных и секрет JWT, и его может прочитать любой пользователь
сервера.

```bash
chmod 600 "$ENV_FILE"
```

**`[FAIL] no .env_develop_* found under /data/*/config/`**

Скрипт ищет файл настроек автоматически и не нашёл его. Либо развёртывание расположено
нестандартно, либо файл отсутствует.

```bash
ls -la /data/*/config/.env* 2>/dev/null
```

Нашёлся? Передайте его явно:

```bash
bash bin/handover_healthcheck.sh --env-file "$ENV_FILE"
```

Ничего нет? Развёртывание настроено неправильно — эскалируйте. Не создавайте новый env-файл:
в существующем хранятся учётные данные, которые невозможно восстановить по памяти.

---

### Containers (контейнеры)

**`[FAIL] cannot talk to Docker as <user>`**

Вашей учётной записи не разрешено использовать Docker.

```bash
groups $(whoami)
```

Если `docker` отсутствует:

```bash
sudo usermod -aG docker $(whoami)
```

Затем **выйдите и войдите снова** — членство в группе применяется только к новому сеансу.

**`[WARN] N sapphire containers running (a full stack is ~10-11)`**

Что-то не запущено. Выясните, что именно:

```bash
docker ps -a --filter name=sapphire- --format "{{.Names}}\t{{.Status}}"
```

Запустите недостающий — обратите внимание, что сначала нужен `read_configuration`:

```bash
cd "$REPO"
source bin/utils/common_functions.sh
read_configuration "$ENV_FILE"
docker compose -f sapphire/docker-compose.yml config --services
```

> Список выше — это имена **контейнеров** (`sapphire-preprocessing-api`); команде ниже нужно
> имя **сервиса** из второго списка (`preprocessing-api`). Это не всегда имя контейнера без
> префикса, поэтому берите его отсюда, а не угадывайте.

```bash
read -rp "Service name (from the second list): " SVC
docker compose -f sapphire/docker-compose.yml up -d "$SVC"
```

**`[WARN] exited container(s): …`**

Контейнер остановился. Прежде чем перезапускать, выясните причину:

```bash
read -rp "Container name: " CTR
docker logs --tail 50 "$CTR"
```

**`[FAIL] N container(s) stuck restarting`**

Контейнер в цикле падений — запускается, падает и перезапускается снова и снова. Причину
покажут логи:

```bash
read -rp "Container name: " CTR
docker logs --tail 80 "$CTR"
```

Частые причины: неверный пароль в env-файле, неготовая база данных или заполненный диск.
Устраните причину — сам по себе перезапуск не поможет.

---

### Service endpoints (конечные точки сервисов)

**`[FAIL] api-gateway /health/ready NOT responding`**

Самое серьёзное сообщение в отчёте. Никто не может читать или записывать данные.

```bash
docker ps --filter name=sapphire-api-gateway --format "{{.Names}} {{.Status}}"
docker logs --tail 50 sapphire-api-gateway
```

Шлюз зависит от остальных сервисов, поэтому сначала проверьте их — база данных, которая не
запускается, утягивает за собой и шлюз.

**`[FAIL] service on :8002 not responding`** (или 8003, 8004, 8005)

| Порт | Сервис | Затрагивает |
|---|---|---|
| 8002 | preprocessing | данные о стоке, метео, снеге |
| 8003 | postprocessing | прогнозы, метрики качества, бюллетени |
| 8004 | user | учётные записи дашборда |
| 8005 | auth | вход в систему |

```bash
docker logs --tail 50 sapphire-preprocessing-api
```

Если сервис не может подключиться к своей базе, проверьте, что база в порядке:

```bash
docker ps --filter name=-db --format "{{.Names}} {{.Status}}"
```

**`[WARN] Luigi :8082 not responding`**

Планировщик не работает, поэтому **сегодня ночью ни один прогноз не будет запущен**. Считайте
это срочным, хотя формально это лишь предупреждение.

```bash
cd "$REPO"
source bin/utils/common_functions.sh
read_configuration "$ENV_FILE"
export COMPOSE_PROJECT_NAME=sapphire
docker compose -f bin/docker-compose-luigi.yml up -d luigi-daemon
```

**`[FAIL] dashboard :5006 returned '000'`**

Синоптики не могут открыть инструмент.

```bash
docker ps --filter name=sapphire-dashboard --format "{{.Names}} {{.Status}}"
docker logs --tail 50 sapphire-dashboard
```

Помните: статус `(unhealthy)` у этого контейнера — норма и не является проблемой. Судите по
тому, открывается ли страница.

---

### Data freshness (актуальность данных)

**`[FAIL] no forecasts in the last 45 days — the pipeline has stopped publishing`**

Серьёзно. Пройдите по шагам из раздела «Recent pipeline runs» ниже, а не гадайте.

**`[WARN] pentad forecasts: newest is <date>, but a run was due <date>`**

Плановый запуск был пропущен. Проверка сама вычисляет, когда прогноз должен был выйти —
пентадный 5-го, 10-го, 15-го, 20-го, 25-го и в последний день месяца; декадный 10-го, 20-го и
в последний день — и сообщает, какой именно отсутствует, так что вычислять самим не нужно.

В день выпуска проверка ждёт до полудня по местному времени, прежде чем что-либо сообщать,
потому что запуск этого дня проходит утром. Значит, это сообщение означает, что запуск уже
должен был завершиться.

1. Найдите лог сбоя:

```bash
ls -lt "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* 2>/dev/null | head -3
```

2. Прочитайте самый свежий:

```bash
grep -E "ERROR|CRITICAL|Error:" $(ls -t "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* | head -1) | tail -15
```

**Если лог заканчивается на `CRITICAL: API write failed for write_linreg_pentad_forecast_data`**

В этом случае сообщение вводит в заблуждение. С базой данных всё в порядке. У линейной регрессии
не было свежих данных по рекам, поэтому она ничего не записала. Убедитесь в этом, посмотрев на
несколько строк выше:

```bash
grep -E "Skipping LR pentad write|site.predictor: nan" $(ls -t "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* | head -1) | tail -3
```

`Skipping LR pentad write: no data for forecast year … Daily discharge data may be missing`
означает, что наблюдений за последние день-два нет в iEasyHydro HF. Чаще всего это случается
после выходных или праздников. Чтобы увидеть, каких дней не хватает:

```bash
docker exec sapphire-preprocessing-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT date, count(discharge) AS stations FROM runoffs
WHERE horizon_type::text ILIKE '\''day'\'' AND date >= CURRENT_DATE - 7
GROUP BY 1 ORDER BY 1;"'
```

Для пентадного прогноза нужны три дня перед датой выпуска. Если какой-либо из этих строк нет
или в ней заметно меньше постов, чем в остальных, данные не внесены.

- **Не перезапускайте пентадный прогноз сразу.** Он будет падать так же, пока данные не появятся,
  а перезапуск загружает только данные за вчера, но никогда — за позавчера.
- **Попросите синоптиков внести недостающие дни в iEasyHydro HF.** Это не неисправность, которую
  можете устранить вы или Поставщик.
- **Когда они подтвердят, что данные внесены**, загрузите недостающие дни, затем перезапустите:

  ```bash
  cd "$REPO" && bash bin/daily_preprunoff_maintenance.sh "$ENV_FILE"
  cd "$REPO" && bash bin/run_pentadal_forecasts.sh "$ENV_FILE"
  ```

  Это единственный случай, когда `daily_preprunoff_maintenance.sh` запускается вручную. Никогда
  не добавляйте его в cron.
- **Если никто его не перезапустит, этот прогноз будет потерян.** Вечернее обслуживание загрузит
  поздние данные, но новый пентадный запуск произойдёт только в следующий день выпуска.

**Проверка состояния не может заметить это заранее.** Об устаревших расходах она предупреждает
только через 7 дней, поэтому двухдневный пропуск всё ещё показывается как `discharge data
current`. Первым признаком будет предупреждение о пентадном прогнозе.

3. После устранения причины перезапустите вручную:

```bash
cd "$REPO" && bash bin/run_pentadal_forecasts.sh "$ENV_FILE"
```

**`[WARN] discharge data stale for: …`**

Данные по рекам перестали поступать. Это обычная причина устаревших прогнозов, и почти всегда
дело в подключении к iEasyHydro — см. соответствующий раздел ниже.

**`[WARN] long-term (month) forecasts: newest is <date>, but a run was due <date>`**

Пропущен плановый долгосрочный запуск. Проверка берёт дни выпуска из собственной долгосрочной
конфигурации этого развёртывания, поэтому срок — реальный, а не предположение.

Долгосрочное прогнозирование включает три отдельных расписания, и каждое оценивается
независимо, так что исправный месячный запуск больше не может скрыть остановившийся сезонный:

| Метка | Чем создаётся |
|---|---|
| `(month)` | режимы `month_*` |
| `(season)` | режимы `seasonal_*` |
| `(quarter)` | режим `quarter` |

Если развёртывание использует только один горизонт, выводится одна строка.

Следующие сообщения здесь — **не** проблема:

- `no long-term run scheduled this month` — сезонный режим, который не работает в текущем
  месяце. Всё в порядке.
- `(seasonal gating unavailable: …)` — срок по-прежнему верный; не удалось лишь проверить,
  работает ли *сезонный* режим в этом месяце, потому что указанный конфиг модели отсутствует.
  Если предупреждение касается сезонного режима, который сейчас не работает, это ложная
  тревога — но на отсутствующий файл стоит посмотреть, поскольку эта модель, возможно, вообще
  не запускается.
- `[due-date check unavailable: …]` — серьёзнее: само расписание не удалось прочитать, и
  проверка перешла на простой критерий устаревания в 120 дней. Прогноз при этом может быть
  вполне актуальным. Указанный путь конфигурации стоит исправить, но это не срочно.

**`[WARN] no long-term forecasts in the last 120 days`**

Долгосрочное прогнозирование настроено, но остановилось. Проверьте его собственный лог:

```bash
ls -lt ~/logs/sapphire_long_term_* 2>/dev/null | head -3
```

Долгосрочные прогнозы запускаются только в настроенные дни выпуска, поэтому убедитесь, что
расписание действительно срабатывает:

```bash
sudo crontab -u sapphire -l | grep -i long_term
```

**`[SKIP] long-term forecasting not configured`**

Корректно для развёртывания, где оно не используется. Если KGHM **всё же** выпускает
долгосрочные прогнозы, в файле настроек отсутствует переменная, включающая эту проверку:

```bash
grep -n "ml_long_term" "$ENV_FILE"
```

**`[WARN] no discharge data in the last 45 days`**

Измерения по рекам не поступали вообще — не просто устарели, а отсутствуют. Почти всегда это
подключение к iEasyHydro (см. раздел ниже). Если подключение исправно, перестала отправлять
данные удалённая сторона: свяжитесь с операторами iEasyHydro и сообщите, что это блокирует
прогнозы.

**`[WARN] skipped — API gateway is down`**

Это не проблема данных — сначала исправьте шлюз (см. «Service endpoints»), затем повторите
проверку.

---

### Recent pipeline runs (недавние запуски конвейера)

**`[WARN] N failure log(s) in the last 3 days`**

Недавно что-то упало. Логи могут относиться к уже решённой проблеме или к текущей.

```bash
ls -lt "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* | head -5
```

Проверьте, были ли сбои за последние 12 часов:

```bash
find "$DATA_DIR"/intermediate_data/docker_logs -name 'failure_log_*' -mmin -720 | wc -l
```

`0` означает, что это история, и логи сами выйдут за 3-дневное окно. Больше `0` — проблема
продолжается; прочитайте самый свежий лог.

Эти файлы большие. Ошибка в конце — смотрите туда:

```bash
tail -40 $(ls -t "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* | head -1)
```

**Лог заканчивается блоком `FORECAST SUMMARY`, и одна модель показывает `FAILED`**

Это долгосрочный запуск, в котором большинство моделей отработали, а одна — нет, например:

```text
LR_Base: SUCCESS
...
MC_ALD: FAILED
```

`0` из 12-часовой проверки выше **не доказывает**, что модель восстановилась. Долгосрочные
прогнозы запускаются только в свои дни выпуска, поэтому запуска с тех пор могло просто не быть.
Спросите базу данных — сравните самый свежий прогноз упавшей модели с моделью, которая
отработала:

```bash
read -rp "Model that FAILED (e.g. MC_ALD): " MODEL
for m in LR_Base "$MODEL"; do
  printf '%-10s ' "$m"
  curl -s "http://localhost:8003/long-forecast/?model=$m&start_date=$(date -d '-60 days' +%F)&limit=10000" \
    | python3 -c "import sys,json; r=json.load(sys.stdin); print(max((x['date'] for x in r), default='none in the last 60 days'))"
done
```

| Результат | Значение |
|---|---|
| У обеих **одинаковая дата** | Модель восстановилась. Лог сбоя — это история. |
| Дата упавшей модели **старше** | Она всё ещё не работает. Эскалируйте (5.3). |
| `none in the last 60 days` у упавшей модели | Она ничего не выдавала два месяца. Эскалируйте (5.3). |

Сбой модели нельзя исправить на сервере — его причина во входных данных модели, а не в
контейнерах, диске или сети. Чтобы увидеть причину, найдите в логе предупреждение самой модели:

```bash
grep -n "$MODEL" $(ls -t "$DATA_DIR"/intermediate_data/docker_logs/failure_log_* | head -1) | grep -E 'WARNING|ERROR' | head -5
```

`skipped operational prediction: required features have no values` означает, что модель
отказалась строить прогноз, потому что для этого периода нет её входной статистики. Прогнозы
остальных моделей сохраняются как обычно; отсутствует только прогноз этой модели на эту дату.

> Эти логи содержат коды станций и значения расходов. Отправляйте их только Поставщику — не
> публикуйте их в чатах, заявках или письмах другим людям.

**`[WARN] docker_logs directory not found`**

Либо развёртывание его никогда не создавало, либо каталог данных определён неверно. Проверьте
путь в разделе **Deployment layout** в начале отчёта.

---

### Cron schedule (расписание cron)

**`[WARN] no cron entries for <user>; the schedule belongs to: sapphire`**

Это не неисправность. Cron привязан к учётной записи, и расписание принадлежит тому, кто его
создал.

```bash
sudo crontab -u sapphire -l
```

**Оставьте задания на месте.** Перенос в другую учётную запись ломает используемые ими пути.

**`[FAIL] cron daemon NOT running — nothing is scheduled`**

Ни один прогноз не будет запущен. Срочно.

```bash
sudo systemctl status cron --no-pager | head -5
sudo systemctl start cron
sudo systemctl enable cron
```

---

### Monitoring (мониторинг)

**`[FAIL] docker-monitor.service is NOT INSTALLED`**
**`[FAIL] dashboard-log-watcher.service is NOT INSTALLED`**

Никто не получает уведомлений, когда что-то ломается. Установите согласно
`doc/monitoring/forecast_tools_monitoring.md`. Две частые ошибки: каждому юниту нужна строка
`Environment="DOCKER_MONITOR_ENV_PATH=<полный путь к env-файлу>"`, и должен быть установлен
`msmtp` (`which msmtp`).

**`[FAIL] <unit> is installed but inactive`**

Юнит есть, но остановлен. Используйте имя юнита из сообщения — это может быть любой из двух:

```bash
read -rp "Unit name from the message: " MUNIT
sudo journalctl -u "$MUNIT" -n 30 --no-pager
```

Выясните причину, прежде чем перезапускать, затем:

```bash
sudo systemctl restart "$MUNIT" && systemctl is-active "$MUNIT"
```

**`[WARN] SMTP variables missing: …`**

Оповещения не могут быть отправлены. В файле настроек должны быть заданы все шесть:

```bash
grep -c "^SAPPHIRE_PIPELINE_SMTP_SERVER=\|^SAPPHIRE_PIPELINE_SMTP_PORT=\|^SAPPHIRE_PIPELINE_SMTP_USERNAME=\|^SAPPHIRE_PIPELINE_SMTP_PASSWORD=\|^SAPPHIRE_PIPELINE_SENDER_EMAIL=\|^SAPPHIRE_PIPELINE_EMAIL_RECIPIENTS=" "$ENV_FILE"
```

Ожидается `6`.

> Даже если весь этот раздел зелёный, оповещения всё равно могут не работать. Единственное
> доказательство — настоящее письмо: вызовите его, остановив и запустив контейнер, и убедитесь,
> что оно пришло.

---

### Backups (резервные копии)

**`[FAIL] backup directory does not exist — no backups are being taken`**

```bash
sudo mkdir -p /var/backups/sapphire && sudo chown $(whoami): /var/backups/sapphire
cd "$REPO" && bash bin/backup_sapphire_db.sh -d /var/backups/sapphire -r 30 -e "$ENV_FILE"
```

Затем убедитесь, что оно есть в расписании:

```bash
sudo crontab -u sapphire -l | grep backup_sapphire
```

**`[FAIL] only N fresh dump(s) — expected 4`**

Резервное копирование остановилось или сохраняются лишь некоторые базы. Запустите вручную и
посмотрите на результат:

```bash
cd "$REPO" && bash bin/backup_sapphire_db.sh -d /var/backups/sapphire -r 30 -e "$ENV_FILE"
echo "Exit: $?"
```

Обычная причина — отсутствие `-e` в строке cron: по умолчанию скрипт использует
`sapphire/.env`, которого в этом развёртывании нет, поэтому он завершается с `Env file not
found` и не создаёт никакой резервной копии.

**`[FAIL] N .FAILED backup artifact(s)`**

Резервное копирование началось, но не смогло завершиться — часто из-за заполненного диска.
Проверьте место, затем снова запустите копирование вручную и прочитайте ошибку.

---

### iEasyHydro HF connection (подключение к iEasyHydro HF)

**`[FAIL] <unit> NOT running — discharge data will go stale`**

Самая частая причина устаревших прогнозов.

```bash
read -rp "Systemd unit name: " UNIT
sudo systemctl status "$UNIT" --no-pager | head -5
sudo journalctl -u "$UNIT" -n 30 --no-pager
sudo systemctl restart "$UNIT"
curl -s http://localhost:5555/api/v1/ | head -c 100
```

Любой HTTP-ответ — даже 404 — означает, что трафик снова идёт. Если юнит не держится, возможно,
не работает удалённая сторона: свяжитесь с операторами iEasyHydro.

**`[FAIL] a tunnel process is running but NO systemd unit manages it`**

Сейчас работает, но **после перезагрузки не поднимется**. Кто-то запустил его вручную.
Зафиксируйте точную команду:

```bash
ps aux | grep -i autossh | grep -v grep
```

Затем оформите её как юнит systemd, чтобы она запускалась автоматически. Не оставляйте это
нерешённым — перезагрузка молча остановит поступление всех данных по рекам.

**`[WARN] no iEasyHydro tunnel unit or process found`**

Скрипт не может определить, как это развёртывание подключается к iEasyHydro. Если данные о
расходах актуальны, всё работает — выясните, как именно, и запишите:

```bash
grep -n "IEASYHYDROHF_HOST" "$ENV_FILE"
```

Публичный веб-адрес означает прямое подключение через интернет, и туннель не нужен.

---

### Disk (диск)

**`[WARN]` с 80%, `[FAIL]` с 90%** — действуйте при первом же `[WARN]`. При 100% базы данных
не могут записывать, и прогнозы останавливаются.

`/`, `/var/lib/docker` и каталог данных обычно показывают **одинаковый** процент: они на одном
диске. Это одна проблема, а не три.

Посмотрите, куда ушло место:

```bash
df -h /
docker system df
sudo du -xh --max-depth=1 / 2>/dev/null | sort -h | tail -10
sudo journalctl --disk-usage
sudo du -sh /var/lib/docker/containers /var/backups/sapphire "$DATA_DIR"/intermediate_data
```

> Не вводите `sudo du -sh /var/lib/docker/*`. Символ `*` раскрывается вашей собственной
> учётной записью ещё до запуска `sudo`, а она не может читать эту папку, — и команда ничего
> не выводит.

На этом сервере место обычно занимают образы Docker.

Безопасно освобождается, в таком порядке:

```bash
docker builder prune -f
docker image prune -f
sudo find /var/lib/docker/containers -name "*-json.log" -size +50M -exec truncate -s 0 {} \;
df -h /
```

> **Не запускайте `docker image prune -a`.** Он удаляет все образы, не привязанные к
> работающему контейнеру, — включая все образы конвейера, которые запускаются только по cron.
> Их пришлось бы скачивать заново. Никогда не добавляйте `--volumes` к любой команде prune:
> тома — это базы данных.

**Всё ещё больше 80%? Поищите старые резервные копии образов для отката:**

```bash
docker images --format "table {{.Repository}}:{{.Tag}}\t{{.CreatedSince}}\t{{.Size}}" | sort
```

Обновление может оставить предыдущую версию каждого образа под вторым тегом, например
`mabesa/sapphire-ml:pre-20261215-rollout` рядом с `mabesa/sapphire-ml:latest`. Эти копии —
быстрый путь назад, если новый выпуск окажется неисправным, и полный набор занимает несколько
ГБ. Удаляйте их только после того, как новый выпуск без сбоев отработал хотя бы один полный
пентадный цикл, — а если обновление делали не вы, сначала спросите Поставщика.

```bash
docker images --format '{{.Repository}}:{{.Tag}}' | grep ':pre-.*-rollout$'                     # проверьте список
docker images --format '{{.Repository}}:{{.Tag}}' | grep ':pre-.*-rollout$' | xargs -r docker rmi
df -h /
```

Не удаляйте ничего с тегом `latest`, `postgres:15` и образы, которые использует работающий
контейнер (`docker ps --format '{{.Image}}'`).

Размер системного журнала ограничен 2 ГБ (`SystemMaxUse=2G` в `/etc/systemd/journald.conf`), и
он сам удаляет свои самые старые записи. Не удаляйте логи журнала вручную — это история
системы, и после удаления её не восстановить. Если `journalctl --disk-usage` показывает
намного больше 2 ГБ, ограничение не задано: эскалируйте (5.3).

Если логи контейнеров продолжают расти, ротация логов не настроена:

```bash
cat /etc/docker/daemon.json 2>&1
```

Файла нет? Создайте его с `max-size: 10m` и `max-file: 3`, затем перезапустите Docker **в
спокойное время** — все контейнеры остановятся и запустятся заново.

---

### Script versions (версии скриптов)

**`[WARN] only N wrapper(s) have the [retcode] fix`**

Скрипты прогнозов на этом сервере — старой версии, которая сообщает об успехе, даже когда
прогноз упал. Пока они не обновлены, **не доверяйте кодам завершения** — судите о запуске по
тому, появился ли новый лог сбоя.

```bash
cd "$REPO" && git pull origin maxat_sapphire_2
grep -l '\[retcode\]' bin/run_*.sh | wc -l
```

Ожидается 5 или больше. Если pull не помог, запросите обновление у Поставщика.

---

### После любого исправления

Повторите проверку и сравните с файлом «до» из 1.1:

```bash
bash "$REPO"/bin/handover_healthcheck.sh
```

Затем запишите, что произошло: симптом, причина, исправление. Следующий человек столкнётся с
этим снова.

---

---

## Глава 5 — Ежедневно

> Переподключались после **«Сначала задайте эти значения»**? Выполните тот блок снова, прежде
> чем продолжать.

Три шага. Выполняйте по порядку.

### 5.1 Запустите проверку состояния

```bash
bash "$REPO"/bin/handover_healthcheck.sh
```

- **Нет `[FAIL]` и `[WARN]`** — делать ничего не нужно. Вы закончили.
- **Есть сообщения** — переходите к 5.2.

Также проверьте почту на наличие оповещений и спросите синоптика, выглядят ли сегодняшние
цифры правильно.

### 5.2 Можете ли вы исправить это сами?

Только семь случаев ниже. Всё остальное — сразу к 5.3. Список намеренно короткий: для каждого
пункта точно указано, когда он применим и как понять, что исправление сработало.

| Если проверка сообщает | Вы можете | Как проверить результат |
|---|---|---|
| Контейнер сервиса остановился | Запустить его: см. главу 4, «Containers». **Только** долгоживущие сервисы — никогда имена, содержащие `-run-`: это завершённые задания конвейера | Проверка показывает его `Up` |
| `cron daemon NOT running` | `sudo systemctl start cron && sudo systemctl enable cron` | `systemctl is-active cron` → `active` |
| Юнит iEasyHydro не работает | Перезапустить: см. главу 4, «iEasyHydro HF connection». **Одна попытка** | `curl -s http://localhost:5555/api/v1/` хоть что-то отвечает |
| `env permissions are 644` | `chmod 600 "$ENV_FILE"` | Повторить проверку состояния |
| Диск заполнен более чем на 80% | `docker builder prune -f`, затем `docker image prune -f`. Всё ещё больше 80%: старые копии образов для отката — см. главу 4, «Disk» | `df -h /` ниже 80% |
| Юнит мониторинга установлен, но неактивен | Перезапустить: см. главу 4, «Monitoring» | `systemctl is-active` → `active` |
| `pentad forecasts: newest is …`, а в логе сбоя есть `Skipping LR pentad write` | Попросить синоптиков внести недостающие дни в iEasyHydro HF, затем выполнить две команды из главы 4, «Data freshness» (загрузка, затем перезапуск) | Проверка показывает пентадные прогнозы `OK` |

**Вместо этого остановитесь и эскалируйте — не пытайтесь сделать это в одиночку:**

- Восстановление базы данных (глава 3.1)
- Смена любого пароля или секрета (глава 2)
- Удаление учётной записи пользователя (глава 3.2)
- Перезапуск самого Docker
- `docker image prune -a` — выглядит безопасно, но удаляет образы, нужные конвейеру
- Очистка файлов логов контейнеров
- Всё, что не названо в таблице выше

> **По одной попытке.** Если та же проблема возвращается после исправления, остановитесь и
> эскалируйте — её вызывает что-то более глубокое, а повторение исправления это скрывает.

После этого повторите проверку состояния и запишите, что произошло: симптом, причина,
исправление.

### 5.3 Если исправить не удаётся — эскалируйте

Одна команда. Она задаёт два вопроса, собирает всё остальное и выводит имя одного файла:

```bash
bash "$REPO"/bin/collect_support_bundle.sh
```

Приложите этот файл к сообщению Поставщику. В нём вывод проверки состояния, список контейнеров,
самые свежие логи сбоев, состояния юнитов systemd, использование диска и версия репозитория —
то, о чём иначе пришлось бы спрашивать в первом же ответе.

> Пароли и ключи удаляются автоматически. Архив **содержит** коды постов и значения расходов,
> поэтому отправляйте его только Поставщику — не пересылайте дальше.

| Критичность | Пример | Первая реакция |
|---|---|---|
| **S1 — отказ** | Прогнозов нет вообще; дашборд не работает | В тот же рабочий день |
| **S2 — деградация** | Не работает одна модель; одна вкладка устарела | 2 рабочих дня |
| **S3 — незначительное** | Косметическая проблема, вопрос | По возможности |

> **Не все проблемы решает Поставщик.** Если не работает сервер iEasyHydro или шлюз данных,
> неисправность на их стороне — свяжитесь с теми, кто их обслуживает. Проверка состояния и лог
> сбоя покажут, где именно.
