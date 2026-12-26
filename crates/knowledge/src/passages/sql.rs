//! The queries of the passage search. `$1` is the tenant and `$2` the contracts of the families in
//! each query that reads the library, so all of them see the same entries.

/// The words of the question `$3`, how many entries have each, and how many entries there are. Each
/// word is counted through the index, and the entries once.
pub(super) const WORDS: &str = "
with library as (
    select count(*) as entries
    from knowledge.search_documents s
    join knowledge.analysis_outputs o on o.output_id = s.latest_output_id
    join knowledge.analysis_runs r on r.run_id = o.run_id
    where s.tenant_ref = $1 and r.contract_version = any($2)
), holding as (
    select w.lexeme, count(*) as entries
    from unnest(to_tsvector('russian', $3)) w
    join knowledge.search_documents s
      on s.search_vector @@ phraseto_tsquery('simple', w.lexeme)
    join knowledge.analysis_outputs o on o.output_id = s.latest_output_id
    join knowledge.analysis_runs r on r.run_id = o.run_id
    where s.tenant_ref = $1 and r.contract_version = any($2)
    group by w.lexeme
)
select w.lexeme, coalesce(h.entries, 0), l.entries
from unnest(to_tsvector('russian', $3)) w
left join holding h on h.lexeme = w.lexeme
cross join library l
order by w.lexeme";

/// The entries with the most weight of the words `$3` with the weights `$4`. A long entry has many
/// words by chance, so half of the places go to the entries with the most weight for their size.
pub(super) const SOURCES: &str = "
with matched as (
    select d.search_document_id, sum(w.weight) as weight,
           sum(w.weight) / power(greatest(octet_length(d.body), 1000), 0.25)
               as density
    from unnest($3::text[], $4::double precision[]) as w(lexeme, weight)
    join knowledge.search_documents d
      on d.search_vector @@ phraseto_tsquery('simple', w.lexeme)
    join knowledge.analysis_outputs o on o.output_id = d.latest_output_id
    join knowledge.analysis_runs r on r.run_id = o.run_id
    where d.tenant_ref = $1 and r.contract_version = any($2)
    group by d.search_document_id
), placed as (
    select search_document_id, least(
               row_number() over (order by weight desc, density desc, search_document_id),
               row_number() over (order by density desc, search_document_id)) as place
    from matched
)
select s.source_ref_id, s.latest_output_id, r.contract_version, s.title, s.lead, s.body
from placed p
join knowledge.search_documents s on s.search_document_id = p.search_document_id
join knowledge.analysis_outputs o on o.output_id = s.latest_output_id
join knowledge.analysis_runs r on r.run_id = o.run_id
order by p.place, s.search_document_id
limit $5";

/// The positions of the texts `$1` that have at least the weight `$4` of the words, the best first. Of two
/// with the same weight the shorter one says it in fewer words.
pub(super) const RANK_PASSAGES: &str = "
select p.position
from unnest($1::text[]) with ordinality as p(content, position)
cross join lateral to_tsvector('russian', p.content) as v(vector)
join unnest($2::text[], $3::double precision[]) as w(lexeme, weight)
  on v.vector @@ phraseto_tsquery('simple', w.lexeme)
group by p.position
having sum(w.weight) >= $4
order by sum(w.weight) desc, min(length(p.content)), p.position
limit $5";

/// The chunks nearest to the vector `$3` under one identity. The added zero keeps the approximate
/// index out: it knows no tenant, so it could give only chunks that the filter then drops.
pub(super) const NEAREST: &str = "
select s.source_ref_id, s.latest_output_id, r.contract_version,
       s.title, c.chunk_text
from knowledge.search_documents s
join knowledge.analysis_outputs o on o.output_id = s.latest_output_id
join knowledge.analysis_runs r on r.run_id = o.run_id
join knowledge.embedding_chunks c on c.source_ref_id = s.source_ref_id
where s.tenant_ref = $1 and r.contract_version = any($2)
  and c.provider = $4 and c.model = $5 and c.prompt_version = $6 and c.chunking_version = $7
  and 1 - (c.embedding <=> $3) >= $8
order by (c.embedding <=> $3) + 0, c.embedding_chunk_id
limit $9";
