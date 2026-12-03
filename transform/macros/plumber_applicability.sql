-- What: Model applicability. Every model declares the sources it reads with
--   {{ plumber_model(requires_sources=['<source>', ...]) }} as its first line. The macro sets
--   the model's `enabled` config (true only when every required source is enabled for the run
--   tenant) and records the requirement in `meta.plumber.requires_sources`, so the static
--   manifest carries it for Dagster.
-- Why: one dbt project serves every tenant, but a tenant only has Bronze tables for the sources
--   it enables. A model whose source is not enabled must not run, query or create anything for
--   that tenant, and nothing enabled may ref it (dbt refuses a ref to a disabled model, so a
--   wrong declaration fails loudly instead of querying a missing table)
--   (docs/adr/0020-model-applicability.md).
-- Component: dbt, at parse time (config is evaluated while parsing), wherever dbt runs.
-- Used by: every model under models/ (and the smoke fixture models); plumber/transform.py reads
--   meta.plumber.requires_sources from target/manifest.json (applicable_models).
-- Uses: var('plumber_sources'): the run tenant's enabled source names (a list), set by
--   plumber/transform.py dbt_vars, or the string '*' for the static manifest built at image
--   build (every model enabled, so the manifest is complete).

{#- The enabled source names of the run, or none for "every source" (static manifest). -#}
{% macro plumber_enabled_sources() -%}
    {%- set value = var('plumber_sources', none) -%}
    {%- if value is none -%}
        {{ exceptions.raise_compiler_error(
            "No plumber_sources var. Run dbt through `plumber dbt <tenant>` (just dbt), which "
            ~ "passes the tenant's enabled sources; the image's static parse passes '*'.") }}
    {%- endif -%}
    {%- if value is string and value == '*' -%}
        {{ return(none) }}
    {%- endif -%}
    {%- if value is string or value is mapping or value is not iterable -%}
        {{ exceptions.raise_compiler_error("plumber_sources must be a list of source names or '*'") }}
    {%- endif -%}
    {{ return(value | map('string') | list) }}
{%- endmacro %}


{#- True when every source in `sources` is enabled for the run (always true for '*'). -#}
{% macro plumber_sources_enabled(sources) -%}
    {%- set enabled = plumber_enabled_sources() -%}
    {%- if enabled is none -%}
        {{ return(true) }}
    {%- endif -%}
    {%- for name in sources -%}
        {%- if name not in enabled -%}
            {{ return(false) }}
        {%- endif -%}
    {%- endfor -%}
    {{ return(true) }}
{%- endmacro %}


{#- Declare a model's required sources: sets enabled and meta.plumber.requires_sources. -#}
{% macro plumber_model(requires_sources) -%}
    {%- if requires_sources is string or requires_sources is not iterable -%}
        {{ exceptions.raise_compiler_error("plumber_model: requires_sources must be a list") }}
    {%- endif -%}
    {%- set required = requires_sources | map('string') | unique | sort | list -%}
    {{ config(enabled=plumber_sources_enabled(required),
              meta={'plumber': {'requires_sources': required}}) }}
{%- endmacro %}
