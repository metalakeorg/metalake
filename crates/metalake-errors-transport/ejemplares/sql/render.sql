-- Núcleo, escrito a mano: la regla de render de metalake-errors (src/render.rs), en SQL, para que el mensaje que un
-- raise_<condición> pone en M sea el mismo texto que Condition::message() da en Rust. La verifican los mismos casos
-- que a Rust (probar.py).
--
-- La regla: un [...] se omite cuando falta el valor de un parámetro de dentro; si lo que queda empieza su lista de
-- parámetros con ", " (el primero era opcional y no está), esa coma pasa a ser ": ". El arreglo se hace sobre el
-- esqueleto antes de meter los valores, así que un valor con comas no lo mueve.

-- El esqueleto de un trozo de plantilla: los literales, y un hueco (U+E000) por cada <parámetro>; los valores, en
-- orden, en `taken`.
create or replace function @schema@.render_walk(template text, shown jsonb, inout skeleton text, inout taken text[])
language plpgsql immutable as $$
declare
  i int := 1;
  n int := length(template);
  ch text;
  depth int;
  j int;
  close_at int;
  piece text;
  name text;
begin
  while i <= n loop
    ch := substr(template, i, 1);
    if ch = '[' then
      depth := 1;
      j := i + 1;
      while j <= n and depth > 0 loop
        if substr(template, j, 1) = '[' then depth := depth + 1; end if;
        if substr(template, j, 1) = ']' then depth := depth - 1; end if;
        j := j + 1;
      end loop;
      close_at := j - 1;
      piece := substr(template, i + 1, close_at - i - 1);
      if @schema@.render_present(piece, shown) then
        select w.skeleton, w.taken into skeleton, taken from @schema@.render_walk(piece, shown, skeleton, taken) w;
      end if;
      i := close_at + 1;
    elsif ch = '<' then
      j := strpos(substr(template, i), '>') + i - 1;
      name := substr(template, i + 1, j - i - 1);
      skeleton := skeleton || U&'\E000';
      taken := taken || replace(coalesce(shown ->> name, ''), U&'\E000', U&'\FFFD');
      i := j + 1;
    else
      skeleton := skeleton || ch;
      i := i + 1;
    end if;
  end loop;
end $$;

-- Si todos los parámetros de un trozo tienen valor.
create or replace function @schema@.render_present(template text, shown jsonb) returns boolean
language sql immutable as $$
  select coalesce(bool_and(shown ? m[1] and shown ->> m[1] is not null), true)
  from regexp_matches(template, '<([a-z_][a-z0-9_]*)>', 'g') m
$$;

-- El mensaje: la plantilla con los valores tal como los lee una persona (`shown`: nombre → texto mostrado).
create or replace function @schema@.render(template text, shown jsonb) returns text
language plpgsql immutable as $$
declare
  skeleton text := '';
  taken text[] := '{}';
  comma int;
  colon int;
  result text := '';
  k int := 0;
  ch text;
begin
  select w.skeleton, w.taken into skeleton, taken from @schema@.render_walk(template, shown, skeleton, taken) w;
  comma := strpos(skeleton, ', ');
  colon := strpos(skeleton, ': ');
  if comma > 0 and (colon = 0 or comma < colon) then
    skeleton := overlay(skeleton placing ': ' from comma for 2);
  end if;
  foreach ch in array regexp_split_to_array(skeleton, '') loop
    if ch = U&'\E000' then
      k := k + 1;
      result := result || taken[k];
    else
      result := result || ch;
    end if;
  end loop;
  return result;
end $$;
