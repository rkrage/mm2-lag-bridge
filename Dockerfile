FROM ruby:3.4-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*

ENV BUNDLE_WITHOUT=development
WORKDIR /app
COPY Gemfile Gemfile.lock mm2-cg-sync.gemspec ./
COPY lib/mm2_cg_sync/version.rb lib/mm2_cg_sync/version.rb
RUN bundle install

FROM ruby:3.4-slim

ENV BUNDLE_WITHOUT=development
WORKDIR /app
COPY --from=build /usr/local/bundle /usr/local/bundle
COPY Gemfile Gemfile.lock mm2-cg-sync.gemspec ./
COPY lib lib
COPY exe exe

USER nobody
ENTRYPOINT ["bundle", "exec", "exe/mm2-cg-sync"]
CMD ["/config/config.yml"]
