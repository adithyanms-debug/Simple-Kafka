package com.example.SimpleKafka.broker;


import lombok.*;

@RequiredArgsConstructor
@Getter
@Setter
@Builder
public class BrokerInfo {
    private final int id;
    private final String host;
    private final int port;

    @Override
    public String toString() {
        return "Broker Info { id = " + id + ", host = " + host + ", port = " + port + "}";
    }

    @Override
    public boolean equals(Object obj) {
        if(this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;

        BrokerInfo other = (BrokerInfo) obj;

        return id == other.id;
    }

    @Override
    public int hashCode() {
        return Integer.hashCode(id);
    }

}
