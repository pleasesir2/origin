package org.playmore.common.chat;

import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class ChatCellAssignmentTest {

    @Test
    public void singleNodeOwnsEveryCell() {
        int[] live = ChatCellAssignment.sorted(List.of(7));
        for (int cell = 0; cell < 32; cell++) {
            assertEquals(7, ChatCellAssignment.ownerOf(cell, live));
        }
    }

    @Test
    public void membershipChangeMovesOnlyTheCellsWhoseModuloChanges() {
        int[] two = ChatCellAssignment.sorted(List.of(4, 1));
        int[] three = ChatCellAssignment.sorted(List.of(4, 9, 1));
        assertArrayEquals(new int[]{1, 4}, two);
        assertEquals(1, ChatCellAssignment.ownerOf(0, two));
        assertEquals(4, ChatCellAssignment.ownerOf(1, two));
        assertEquals(1, ChatCellAssignment.ownerOf(0, three));
        assertEquals(4, ChatCellAssignment.ownerOf(1, three));
        assertEquals(9, ChatCellAssignment.ownerOf(2, three));
    }

    @Test
    public void emptyRosterHasNoOwner() {
        assertEquals(0, ChatCellAssignment.ownerOf(3, ChatCellAssignment.sorted(List.of())));
        assertEquals(0, ChatCellAssignment.ownerOf(3, new int[0]));
    }
}
