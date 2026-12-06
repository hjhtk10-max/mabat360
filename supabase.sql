create table if not exists public.editor_posts (id text primary key, data jsonb not null);
alter table public.editor_posts enable row level security;
revoke all on public.editor_posts from anon, authenticated;
grant select, insert on public.editor_posts to service_role;
