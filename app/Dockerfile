# App image: the two ingestion endpoints (Apache + mod_php, as v2 runs PHP), and the same image runs the
# subscribers and the reconciler (PHP CLI).
FROM php:8.3-apache

RUN docker-php-ext-install pdo_mysql pcntl \
 && pecl install redis-6.1.0 \
 && docker-php-ext-enable redis \
 && mv "$PHP_INI_DIR/php.ini-production" "$PHP_INI_DIR/php.ini"

# Apache prefork worker limit from APACHE_MAX_WORKERS (recorded with every run: a worker limit caps
# throughput, one of the explanations the reviewer asks to rule out).
COPY apache-exp.conf /etc/apache2/conf-enabled/zz-exp.conf

COPY src/ /srv/exp/src/
COPY workers/ /srv/exp/workers/
COPY public/ /var/www/html/
