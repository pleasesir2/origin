package org.playmore.common.msg;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;


import java.io.Serial;
import java.io.Serializable;
import java.util.Objects;

public record ChannelId(String channelId, int gatewayServerId) implements Serializable, Cloneable {

    private static final Logger log = LogManager.getLogger(ChannelId.class);


    @Serial
    private static final long serialVersionUID = 7089472473653904670L;

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof ChannelId(String id, int serverId))) {
            return false;
        }
        return gatewayServerId() == serverId && Objects.equals(channelId(), id);
    }

    @Override
    public int hashCode() {
        return channelId.hashCode();
    }

    @Override
    public Object clone() {
        try {
            return super.clone();
        } catch (CloneNotSupportedException e) {
            log.error("channelId clone failure, e: ", e);
        }
        return null;
    }

}
