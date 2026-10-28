FROM python:3.12-slim
RUN pip install --no-cache-dir dbt-clickhouse==1.9.7 \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin dbt \
    && mkdir -p /usr/app/target /usr/app/logs /usr/app/dbt_packages \
    && chown -R dbt:dbt /usr/app
WORKDIR /usr/app
# Bake the example profile so the image works without a host-side profiles.yml;
# compose also bind-mounts profiles.yml.example over /usr/app/profiles.yml.
COPY --chown=dbt:dbt profiles.yml.example /usr/app/profiles.yml
COPY --chown=dbt:dbt dbt_project.yml /usr/app/dbt_project.yml
COPY --chown=dbt:dbt models /usr/app/models
USER dbt
ENTRYPOINT ["dbt"]
