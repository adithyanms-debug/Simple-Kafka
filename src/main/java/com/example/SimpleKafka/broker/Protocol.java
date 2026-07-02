package com.example.SimpleKafka.broker;


import java.nio.ByteBuffer;

public class Protocol {

    //client requests type
    public static final byte PRODUCE = 0*01;
    public static final byte FETCH = 0*02;
    public static final byte METADATA = 0*03;
    public static final byte CREATE_TOPIC = 0*04;

    //Broker response types
    public static final byte PRODUCE_RESPONSE = 0*11;
    public static final byte FETCH_RESPONSE = 0*12;

    public static ByteBuffer encodeProducerRequest(String topic, int partition, byte[] message) {
        ByteBuffer buffer = ByteBuffer.allocate(11 + topic.length() + message.length);
        buffer.put(PRODUCE);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(partition);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();

        return buffer;
    }

    public static ByteBuffer encodeFetchRequest(String topic, int partition, long offset, int maxBytes) {
        ByteBuffer buffer = ByteBuffer.allocate(19 + topic.length());
        buffer.put(FETCH);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxBytes);
        buffer.flip();

        return buffer;
    }

    public static ByteBuffer encodeMetadataRequest() {
        ByteBuffer buffer =
    }
}
