
class Slots {
  constructor() {
    this.ranges = [];
  }

  addSlots(min, max, list) {
    this.ranges.push({ min, max, list });
  }

  getList(slot) {
    let low = 0;
    let high = this.ranges.length - 1;

    while (low <= high) {
      const middle = Math.floor((low + high) / 2);
      const range = this.ranges[middle];

      if (slot < range.min) {
        high = middle - 1;
      } else if (slot >= range.max) {
        low = middle + 1;
      } else {
        return range.list;
      }
    }

    return undefined;
  }
}

module.exports = Slots;
