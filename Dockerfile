FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py auth.py manage_users.py ./
COPY static/ static/
# DATA_DIR=/data — контракт образа: сюда монтируется том (compose/k8s).
# HOST/PORT намеренно не заданы: дефолты в app.py (0.0.0.0:8080),
# при необходимости переопределяются в рантайме (-e PORT=...).
ENV DATA_DIR=/data
# Непривилегированный пользователь по умолчанию: сервис не работает от root.
# /data принадлежит ему, чтобы именованный том (compose) унаследовал владельца.
# Если хотите, чтобы файлы в примонтированном каталоге хоста принадлежали
# вам, запускайте контейнер от своего пользователя:
#   docker run --user $(id -u):$(id -g) ...   (или user: в compose)
RUN useradd --create-home --uid 10001 app \
 && mkdir -p /data && chown app:app /data
USER app
EXPOSE 8080
CMD ["python", "app.py"]
