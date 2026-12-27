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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Calendar;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.polypheny.jdbc.meta.PolyphenyColumnMeta;
import org.polypheny.jdbc.types.TypedValue;
import org.polypheny.prism.ProtoNull;
import org.polypheny.prism.ProtoValue;

class ResultSetNullValueTest {

    private static ResultSet nullColumn( int jdbcType ) throws SQLException {
        TypedValue value = new TypedValue( ProtoValue.newBuilder().setNull( ProtoNull.newBuilder().build() ).build() );
        ResultSet resultSet = new PolyphenyResultSet(
                Collections.singletonList( PolyphenyColumnMeta.fromSpecification( 0, "A", "T", jdbcType ) ),
                Collections.singletonList( Collections.singletonList( value ) ) );
        assertTrue( resultSet.next() );
        return resultSet;
    }


    @Test
    void getDateReturnsNull() throws SQLException {
        try ( ResultSet resultSet = nullColumn( Types.DATE ) ) {
            assertNull( resultSet.getDate( 1 ) );
            assertTrue( resultSet.wasNull() );
            assertNull( resultSet.getDate( 1, Calendar.getInstance() ) );
        }
    }


    @Test
    void getTimeReturnsNull() throws SQLException {
        try ( ResultSet resultSet = nullColumn( Types.TIME ) ) {
            assertNull( resultSet.getTime( 1 ) );
            assertTrue( resultSet.wasNull() );
            assertNull( resultSet.getTime( 1, Calendar.getInstance() ) );
        }
    }


    @Test
    void getBooleanReturnsFalse() throws SQLException {
        try ( ResultSet resultSet = nullColumn( Types.BOOLEAN ) ) {
            assertFalse( resultSet.getBoolean( 1 ) );
            assertTrue( resultSet.wasNull() );
        }
    }

}
