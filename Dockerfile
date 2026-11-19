FROM ruby:3.4-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*

ENV BUNDLE_WITHOUT=development
WORKDIR /app
COPY Gemfile mm2-lag-bridge.gemspec ./
COPY lib/mm2_lag_bridge/version.rb lib/mm2_lag_bridge/version.rb
RUN bundle install

FROM ruby:3.4-slim

ENV BUNDLE_WITHOUT=development
WORKDIR /app
COPY --from=build /usr/local/bundle /usr/local/bundle
# Gemfile.lock isn't checked in (this is a library); reuse the one resolved in the build stage.
COPY --from=build /app/Gemfile /app/Gemfile.lock /app/mm2-lag-bridge.gemspec ./
COPY lib lib
COPY exe exe

USER nobody
ENTRYPOINT ["bundle", "exec", "exe/mm2-lag-bridge"]
CMD ["/config/config.yml"]
