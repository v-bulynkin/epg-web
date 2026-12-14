#!/usr/bin/env python3
"""
Управление аккаунтами EPG Web (веб-регистрации нет — аккаунты
создаёт администратор вручную).

Примеры:
  python manage_users.py add alice              # пароль спросит интерактивно
  python manage_users.py add alice secret       # пароль из аргумента
  python manage_users.py passwd alice           # сменить пароль
  python manage_users.py list
  python manage_users.py del alice

База аккаунтов: auth.db в DATA_DIR (та же база, что использует app.py).
"""

import argparse
import getpass
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import auth

DATA_DIR = os.environ.get("DATA_DIR", "").strip() or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "data")


def prompt_password(login, confirm=True):
    pw = getpass.getpass(f"Пароль для «{login}»: ")
    if not pw:
        print("Пароль не задан — отменено.", file=sys.stderr)
        sys.exit(1)
    if confirm:
        pw2 = getpass.getpass("Повторите пароль: ")
        if pw != pw2:
            print("Пароли не совпадают — отменено.", file=sys.stderr)
            sys.exit(1)
    return pw


def main():
    p = argparse.ArgumentParser(description="Аккаунты EPG Web")
    sub = p.add_subparsers(dest="cmd", required=True)

    pa = sub.add_parser("add", help="создать аккаунт или сбросить пароль")
    pa.add_argument("login")
    pa.add_argument("password", nargs="?", help="если не задан — спросить")

    pp = sub.add_parser("passwd", help="сменить пароль (то же, что add)")
    pp.add_argument("login")
    pp.add_argument("password", nargs="?")

    sub.add_parser("list", help="список аккаунтов")

    pd = sub.add_parser("del", help="удалить аккаунт (и его избранное)")
    pd.add_argument("login")

    args = p.parse_args()
    auth.init(DATA_DIR)

    if args.cmd in ("add", "passwd"):
        login = args.login.strip().lower()
        password = args.password or prompt_password(login)
        existed = login in [u[0] for u in auth.list_users()]
        auth.add_user(login, password)
        print(("Пароль изменён: " if existed else "Аккаунт создан: ") + login)
    elif args.cmd == "list":
        users = auth.list_users()
        if not users:
            print("Аккаунтов нет.")
        for login, created in users:
            when = datetime.fromtimestamp(created).strftime("%Y-%m-%d %H:%M")
            print(f"{login}\t(создан {when})")
    elif args.cmd == "del":
        if auth.delete_user(args.login.strip().lower()):
            print(f"Аккаунт удалён: {args.login.strip().lower()}")
        else:
            print(f"Аккаунт не найден: {args.login}", file=sys.stderr)
            sys.exit(1)


if __name__ == "__main__":
    main()