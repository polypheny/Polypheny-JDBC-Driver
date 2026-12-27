/*
 * Copyright 2019-2024 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import org.junit.jupiter.api.Test;
import org.polypheny.jdbc.meta.PolyphenyColumnMeta;
import org.polypheny.jdbc.types.TypedValue;
import org.polypheny.prism.ProtoDate;
import org.polypheny.prism.ProtoTime;
import org.polypheny.prism.ProtoTimestamp;
import org.polypheny.prism.ProtoValue;

class ResultSetTemporalStringTest {

    private static final LocalDateTime STORED = LocalDateTime.of( 2024, 3, 8, 15, 19, 10, 120_000_000 );


    private static ResultSet storedRow() throws SQLException {
        List<PolyphenyColumnMeta> columns = Arrays.asList(
                PolyphenyColumnMeta.fromSpecification( 0, "D", "T", Types.DATE ),
                PolyphenyColumnMeta.fromSpecification( 1, "T", "T", Types.TIME ),
                PolyphenyColumnMeta.fromSpecification( 2, "TS", "T", Types.TIMESTAMP ) );
        List<TypedValue> row = Arrays.asList(
                new TypedValue( ProtoValue.newBuilder().setDate( ProtoDate.newBuilder().setDate( STORED.toLocalDate().toEpochDay() ).build() ).build() ),
                new TypedValue( ProtoValue.newBuilder().setTime( ProtoTime.newBuilder().setTime( (int) (STORED.toLocalTime().toNanoOfDay() / 1_000_000) ).build() ).build() ),
                new TypedValue( ProtoValue.newBuilder().setTimestamp( ProtoTimestamp.newBuilder().setTimestamp( STORED.toInstant( ZoneOffset.UTC ).toEpochMilli() ).build() ).build() ) );
        ResultSet resultSet = new PolyphenyResultSet( columns, Collections.singletonList( row ) );
        assertTrue( resultSet.next() );
        return resultSet;
    }


    private static void assertStoredValue( String timeZone ) throws SQLException {
        TimeZone original = TimeZone.getDefault();
        TimeZone.setDefault( TimeZone.getTimeZone( timeZone ) );
        try ( ResultSet resultSet = storedRow() ) {
            assertEquals( "2024-03-08", resultSet.getString( "D" ) );
            assertEquals( "15:19:10", resultSet.getString( "T" ) );
            assertEquals( "2024-03-08 15:19:10.12", resultSet.getString( "TS" ) );

            assertEquals( resultSet.getDate( "D" ).toString(), resultSet.getString( "D" ) );
            assertEquals( resultSet.getTime( "T" ).toString(), resultSet.getString( "T" ) );
            assertEquals( resultSet.getTimestamp( "TS" ).toString(), resultSet.getString( "TS" ) );
        } finally {
            TimeZone.setDefault( original );
        }
    }


    @Test
    void getStringReturnsStoredValueInUtc() throws SQLException {
        assertStoredValue( "UTC" );
    }


    @Test
    void getStringReturnsStoredValueWestOfUtc() throws SQLException {
        assertStoredValue( "America/New_York" );
    }


    @Test
    void getStringReturnsStoredValueEastOfUtc() throws SQLException {
        assertStoredValue( "Asia/Kolkata" );
    }

}
