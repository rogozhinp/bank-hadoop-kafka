package com.bank.fx.trade.hbase;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.springframework.stereotype.Repository;

import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;

/**
 * Reads / writes {@code cf:profile} on {@code fx:counterparty_profile}.
 * The {@code cf:audit} family (history) is owned by an out-of-band
 * loader; the trade-service never writes there.
 */
@Repository
public class CounterpartyHBaseRepository {

    private static final byte[] CF_PROFILE  = Bytes.toBytes("profile");
    private static final byte[] Q_NAME      = Bytes.toBytes("name");
    private static final byte[] Q_COUNTRY   = Bytes.toBytes("country");
    private static final byte[] Q_SANCTION  = Bytes.toBytes("sanctioned");
    private static final byte[] Q_RISK      = Bytes.toBytes("riskScore");
    private static final byte[] Q_UPDATED   = Bytes.toBytes("updatedAt");

    private final Connection connection;
    private final TableName tableName;

    public CounterpartyHBaseRepository(Connection connection,
                                       TableName counterpartyProfileTable) {
        this.connection = connection;
        this.tableName = counterpartyProfileTable;
    }

    public Optional<CounterpartyProfile> findById(long counterpartyId) {
        try (Table table = connection.getTable(tableName)) {
            var get = new Get(RowKeys.forCounterparty(counterpartyId)).addFamily(CF_PROFILE);
            Result result = table.get(get);
            if (result.isEmpty()) return Optional.empty();
            return Optional.of(parse(counterpartyId, result));
        } catch (IOException e) {
            throw new HBaseAccessException("hbase get failed for counterparty " + counterpartyId, e);
        }
    }

    public void put(CounterpartyProfile profile) {
        try (Table table = connection.getTable(tableName)) {
            var put = new Put(RowKeys.forCounterparty(profile.id()));
            put.addColumn(CF_PROFILE, Q_NAME,     Bytes.toBytes(profile.name()));
            put.addColumn(CF_PROFILE, Q_COUNTRY,  Bytes.toBytes(profile.country()));
            put.addColumn(CF_PROFILE, Q_SANCTION, Bytes.toBytes(profile.sanctioned()));
            put.addColumn(CF_PROFILE, Q_RISK,     Bytes.toBytes(profile.riskScore()));
            long ts = profile.updatedAt() == null ? Instant.now().toEpochMilli()
                    : profile.updatedAt().toInstant().toEpochMilli();
            put.addColumn(CF_PROFILE, Q_UPDATED, Bytes.toBytes(ts));
            table.put(put);
        } catch (IOException e) {
            throw new HBaseAccessException("hbase put failed for counterparty " + profile.id(), e);
        }
    }

    private static CounterpartyProfile parse(long id, Result result) {
        byte[] name      = result.getValue(CF_PROFILE, Q_NAME);
        byte[] country   = result.getValue(CF_PROFILE, Q_COUNTRY);
        byte[] sanction  = result.getValue(CF_PROFILE, Q_SANCTION);
        byte[] risk      = result.getValue(CF_PROFILE, Q_RISK);
        byte[] updatedAt = result.getValue(CF_PROFILE, Q_UPDATED);
        OffsetDateTime updated = updatedAt == null
                ? null
                : OffsetDateTime.ofInstant(Instant.ofEpochMilli(Bytes.toLong(updatedAt)), ZoneOffset.UTC);
        return new CounterpartyProfile(
                id,
                name == null ? null : Bytes.toString(name),
                country == null ? null : Bytes.toString(country),
                sanction != null && Bytes.toBoolean(sanction),
                risk == null ? 0 : Bytes.toInt(risk),
                updated);
    }
}
