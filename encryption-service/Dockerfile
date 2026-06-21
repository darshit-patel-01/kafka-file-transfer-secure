
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 5000

ARG APP_ENV

ENV APP_ENV=${APP_ENV}

CMD ["sh", "-c", "if [ \"$APP_ENV\" = \"local\" ]; then python app.py; else gunicorn -w 4 -b 0.0.0.0:5000 app:app; fi"]
