FROM composer:2 AS composer
FROM php:8.4-cli-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends git librdkafka-dev unzip \
    && pecl install rdkafka-6.0.5 \
    && docker-php-ext-enable rdkafka \
    && docker-php-ext-install pcntl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=composer /usr/bin/composer /usr/local/bin/composer
ENV COMPOSER_ALLOW_SUPERUSER=1
WORKDIR /harness
COPY composer.json composer.lock ./
RUN composer install --no-interaction --no-dev --prefer-dist
COPY run.php ./
ENTRYPOINT ["php", "/harness/run.php"]
