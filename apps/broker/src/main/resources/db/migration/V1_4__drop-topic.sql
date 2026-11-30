-- Sletter alt som er lagret for et topic (records, offsets og leases).
-- Bruk: select * from drop_topic('MY_TOPIC');
create or replace function drop_topic(p_topic text)
    returns table
            (
                deleted_records          bigint,
                deleted_consumer_offsets bigint,
                deleted_consumer_leases  bigint
            )
    language plpgsql
as
$$
begin
    -- Samme lås som publish (RecordsService.PublishLock), slik at pågående publiseringer ikke blandes med slettingen
    perform pg_advisory_xact_lock(hashtextextended(p_topic, 1231231));

    delete from records where topic = p_topic;
    get diagnostics deleted_records = row_count;

    delete from consumer_offsets where topic = p_topic;
    get diagnostics deleted_consumer_offsets = row_count;

    delete from consumer_leases where topic = p_topic;
    get diagnostics deleted_consumer_leases = row_count;

    return next;
end;
$$;

-- Kun eier (admin-brukeren som kjører migreringene) og superbrukere skal kunne kjøre funksjonen
revoke execute on function drop_topic(text) from public;
